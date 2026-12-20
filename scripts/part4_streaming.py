"""Partie 4 : Structured Streaming depuis Kafka (topic orders).

Lancement (producteur actif dans une 2e fenetre) :
    docker compose exec -e DURATION=240 jupyter python3 /workspace/scripts/part4_streaming.py

Variables : DURATION (secondes, defaut 240) | STARTING (latest|earliest, defaut latest)
Quatre requetes tournent en parallele dans la meme application :
  1. console_raw     : flux type, sink console, outputMode append
  2. bronze_raw      : JSON brut -> lake/bronze/orders_raw/ (checkpoint dedie)
  3. counts_complete : nb de commandes par ville et statut, console, outputMode complete
  4. watermark_10min : fenetres de 10 min avec watermark de 10 min, console, outputMode update
"""
import json
import os
import time

from pyspark.sql import functions as F

from common import KAFKA_PKG, LAKE, get_spark
from streaming_logic import parse_kafka

DURATION = int(os.getenv("DURATION", "240"))
STARTING = os.getenv("STARTING", "latest")

spark = get_spark("Projet-BigData2-Partie4-Streaming", packages=[KAFKA_PKG],
                  cores_max=3, shuffle_partitions=4)

# 1. Lecture du topic Kafka (table "infinie" : chaque micro-batch ajoute des lignes)
kafka_df = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("subscribe", "orders")
            .option("startingOffsets", STARTING)
            .option("failOnDataLoss", "false")
            .load())

# 2. value (octets) -> colonnes typees avec from_json
orders = parse_kafka(kafka_df)

# 3. Sink console, mode append : chaque micro-batch affiche ses nouvelles lignes
q_console = (orders.select("order_id", "city", "status", "amount_mad", "event_time", "kafka_partition",
                           "kafka_offset")
             .writeStream.queryName("console_raw").format("console").outputMode("append")
             .option("truncate", "false").option("numRows", 8)
             .trigger(processingTime="5 seconds").start())

# 4. Flux brut en JSON -> Bronze (un fichier texte = les lignes JSON telles que lues dans Kafka)
q_bronze = (kafka_df.select(F.col("value").cast("string").alias("value"))
            .writeStream.queryName("bronze_raw").format("text").outputMode("append")
            .option("path", f"{LAKE}/bronze/orders_raw/")
            .option("checkpointLocation", f"{LAKE}/checkpoints/bronze_orders_raw")
            .trigger(processingTime="10 seconds").start())

# 5. Commandes par ville et statut, outputMode complete : toute la table de resultat a chaque batch
q_counts = (orders.groupBy("city", "status").count().orderBy("city", "status")
            .writeStream.queryName("counts_complete").format("console").outputMode("complete")
            .option("truncate", "false").option("numRows", 30)
            .trigger(processingTime="10 seconds").start())

# 6. Watermark de 10 min + fenetre de 10 min : les evenements trop en retard sont ignores
q_wm = (orders.withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "10 minutes").alias("fenetre"), "city").count()
        .writeStream.queryName("watermark_10min").format("console").outputMode("update")
        .option("truncate", "false").option("numRows", 12)
        .trigger(processingTime="10 seconds").start())

# 7. Suivi du watermark dans les logs : c'est la preuve pour expliquer un evenement en retard
print(f"\n>> 4 requetes demarrees. Duree : {DURATION}s. Le suivi du watermark s'affiche toutes les 20s.\n")
end = time.time() + DURATION
while time.time() < end:
    time.sleep(20)
    for q in spark.streams.active:
        if q.exception():
            print("!! Requete en erreur :", q.name, q.exception())
    p = q_wm.lastProgress
    if p:
        dropped = [s.get("numRowsDroppedByWatermark") for s in p.get("stateOperators", [])]
        print("[WATERMARK]", json.dumps({
            "batchId": p["batchId"],
            "eventTime": p.get("eventTime"),          # min / avg / max / watermark
            "numRowsDroppedByWatermark": dropped,      # lignes ecartees car trop en retard
            "inputRowsPerSecond": p.get("inputRowsPerSecond")}, ensure_ascii=False))

for q in spark.streams.active:
    q.stop()
print("\n>> Requetes arretees. Verifiez Bronze : mc ls --recursive local/lake/bronze/orders_raw/")
spark.stop()
