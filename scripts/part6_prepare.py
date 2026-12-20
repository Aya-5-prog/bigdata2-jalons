"""Partie 6 - etape 1 : generer les sommets et aretes et les ecrire en Parquet (entree GraphFrames ET GraphX).

    docker compose exec jupyter python3 /workspace/scripts/part6_prepare.py
Sortie : lake/silver/graph_input/vertices et lake/silver/graph_input/edges
"""
import os

from pyspark.sql.types import StringType, StructField, StructType

from common import LAKE, get_spark
from graph_data import generate

BASE = os.getenv("GRAPH_BASE", LAKE)

spark = get_spark("Projet-BigData2-Partie6-Prepare", cores_max=2, shuffle_partitions=4) \
    if BASE.startswith("s3a") else None
if spark is None:  # essai hors cluster
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[2]").getOrCreate()

vertices, edges = generate()
v_schema = StructType([StructField(n, StringType(), False) for n in ("id", "tenant_id", "type", "name")])
e_schema = StructType([StructField(n, StringType(), False) for n in ("src", "dst", "relationship", "tenant_id")])
v = spark.createDataFrame(vertices, v_schema)
e = spark.createDataFrame(edges, e_schema)

# Controle d'unicite des identifiants : aucune collision entre entreprises clientes
assert v.count() == v.select("id").distinct().count(), "identifiants de sommets en double"
assert v.filter("NOT id LIKE concat(tenant_id, ':%')").count() == 0, "id non prefixe par son tenant"

v.write.mode("overwrite").parquet(f"{BASE}/silver/graph_input/vertices")
e.write.mode("overwrite").parquet(f"{BASE}/silver/graph_input/edges")
print(f"Sommets : {v.count()} | Aretes : {e.count()}")
v.groupBy("tenant_id", "type").count().orderBy("tenant_id", "type").show()
e.groupBy("tenant_id", "relationship").count().orderBy("tenant_id", "relationship").show()
spark.stop()
