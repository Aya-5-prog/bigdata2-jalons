"""Partie 5 : sessions de livreurs calculees en BATCH sur Silver.

En streaming, session_window n'accepte que le mode append (sessions finalisees seulement) : avec un
producteur continu, un livreur n'est jamais inactif 5 min et sa session ne se ferme pas. Ce script
applique la meme fonction sur les donnees deja ecrites pour obtenir les durees de session.

    docker compose exec jupyter python3 /workspace/scripts/part5_sessions_batch.py
"""
from pyspark.sql import functions as F

from common import LAKE, get_spark
from streaming_logic import courier_sessions

spark = get_spark("Projet-BigData2-Partie5-Sessions", cores_max=1, shuffle_partitions=4)
silver = spark.read.parquet(f"{LAKE}/silver/orders_clean/")
sessions = courier_sessions(silver, gap_minutes=5)
print("Sessions calculees :", sessions.count())
sessions.orderBy(F.desc("duree_min")).show(10, False)
sessions.agg(F.round(F.avg("duree_min"), 1).alias("duree_moyenne_min"),
             F.max("duree_min").alias("duree_max_min")).show()
spark.stop()
