"""Partie 5 : pipeline de production Spark-Kafka (Bronze -> Silver -> Gold).

    docker compose exec -e DURATION=1500 jupyter python3 /workspace/scripts/part5_pipeline.py

Variables : DURATION (s, defaut 1500) | WATERMARK (defaut "10 minutes") | STARTING (defaut latest)
Les checkpoints sont fixes (lake/checkpoints/...) : relancer le script reprend la ou il s'est arrete.
Pour repartir de zero : supprimer lake/checkpoints/, lake/silver/orders_clean/ et lake/gold/kpi_city_10min/.

Requetes :
  silver  : flux dedoublonne + enrichi -> Parquet partitionne par city et date
  gold    : KPI tumbling 10 min par ville -> table Delta (mode append : une fenetre est ecrite une fois
            finalisee, c.-a-d. quand le watermark a depasse sa fin -> compter 15 a 20 min avant les
            premieres lignes avec un watermark de 10 min)
  cancel  : taux d'annulation, fenetre glissante 10 min / 5 min (console)
  session : sessions de livreurs, inactivite 5 min (console, append : sessions finalisees seulement)
"""
import json
import os
import time

from common import (DELTA_PKG, KAFKA_PKG, LAKE, get_spark, read_restaurants)
from streaming_logic import (cancel_rate_sliding, courier_sessions, dedupe, enrich, parse_kafka,
                             tumbling_kpi)

DURATION = int(os.getenv("DURATION", "1500"))
WATERMARK = os.getenv("WATERMARK", "10 minutes")
STARTING = os.getenv("STARTING", "latest")

SILVER = f"{LAKE}/silver/orders_clean/"
GOLD = f"{LAKE}/gold/kpi_city_10min/"
CK = f"{LAKE}/checkpoints"

spark = get_spark("Projet-BigData2-Partie5-Pipeline", packages=[KAFKA_PKG], delta=True,
                  cores_max=3, shuffle_partitions=4)

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "orders")
       .option("startingOffsets", STARTING)
       .option("failOnDataLoss", "false")
       .load())

orders = parse_kafka(raw)
clean = dedupe(orders, WATERMARK)                       # 1. nettoyage + dedoublonnage
restaurants = read_restaurants(spark)                    # referentiel statique
silver_df = enrich(clean, restaurants)                   # 2. jointure stream-static + distance_band

# 3. Sink Silver : Parquet partitionne par city et date
q_silver = (silver_df.writeStream.queryName("silver").format("parquet").outputMode("append")
            .partitionBy("city", "date")
            .option("path", SILVER).option("checkpointLocation", f"{CK}/silver_orders_clean")
            .trigger(processingTime="15 seconds").start())

# 5. Sink Gold : KPI de la fenetre tumbling en Delta Lake
q_gold = (tumbling_kpi(clean).writeStream.queryName("gold").format("delta").outputMode("append")
          .option("path", GOLD).option("checkpointLocation", f"{CK}/gold_kpi_city_10min")
          .trigger(processingTime="30 seconds").start())

# 4. Autres fenetres, affichees en console
q_cancel = (cancel_rate_sliding(clean).writeStream.queryName("cancel_sliding").format("console")
            .outputMode("update").option("truncate", "false").option("numRows", 10)
            .trigger(processingTime="30 seconds").start())
q_session = (courier_sessions(clean).writeStream.queryName("courier_sessions").format("console")
             .outputMode("append").option("truncate", "false").option("numRows", 10)
             .trigger(processingTime="30 seconds").start())

print(f"\n>> Pipeline demarre (watermark = {WATERMARK}, duree = {DURATION}s)\n")
end = time.time() + DURATION
while time.time() < end:
    time.sleep(30)
    for q in spark.streams.active:
        if q.exception():
            print("!! Requete en erreur :", q.name, q.exception())
    p = q_silver.lastProgress
    if p:
        print("[SILVER]", json.dumps({"batchId": p["batchId"], "numInputRows": p["numInputRows"],
                                       "startOffset": p["sources"][0]["startOffset"],
                                       "endOffset": p["sources"][0]["endOffset"]}))

for q in spark.streams.active:
    q.stop()
print("\n>> Pipeline arrete. Les checkpoints permettent de reprendre au bon offset.")
spark.stop()
