"""Partie 6 - etape 4 : comparer GraphX et GraphFrames sur un meme sous-graphe (par defaut le tenant T1).

    docker compose exec jupyter python3 /workspace/scripts/part6_compare.py [T1]
"""
import json
import os
import sys

from pyspark.sql import functions as F

from common import LAKE, RESULTS_DIR, get_spark

BASE = os.getenv("GRAPH_BASE", LAKE)
tenant = sys.argv[1] if len(sys.argv) > 1 else "T1"
if BASE.startswith("s3a"):
    spark = get_spark("Projet-BigData2-Partie6-Compare", cores_max=1, shuffle_partitions=4)
else:
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[2]").getOrCreate()

gf = (spark.read.parquet(f"{BASE}/gold/graph_analysis/graphframes_degrees")
      .filter(F.col("tenant_id") == tenant)
      .select("id", F.col("degree").alias("gf_degree"), F.col("in_degree").alias("gf_in"),
              F.col("out_degree").alias("gf_out")))
gx = (spark.read.parquet(f"{BASE}/gold/graph_analysis/graphx_metrics")
      .filter(F.col("tenant_id") == tenant)
      .select("id", F.col("degree").alias("gx_degree"), F.col("in_degree").alias("gx_in"),
              F.col("out_degree").alias("gx_out")))

j = gf.join(gx, "id", "outer").na.fill(0)
n = j.count()
diff = j.filter((F.col("gf_degree") != F.col("gx_degree")) | (F.col("gf_in") != F.col("gx_in"))
                | (F.col("gf_out") != F.col("gx_out")))
n_diff = diff.count()
print(f"\n=== Comparaison des degres, tenant {tenant} : {n} sommets, {n_diff} difference(s) ===")
j.orderBy(F.desc("gf_degree")).show(8, False)
if n_diff:
    diff.show(20, False)

timings = {}
for p in (f"{RESULTS_DIR}/timings.json", f"{RESULTS_DIR}/part6_graphx_timing.json"):
    if os.path.exists(p):
        timings.update(json.load(open(p)))
print("Temps d'execution :", {k: v for k, v in timings.items() if k.startswith("part6")})
spark.stop()
