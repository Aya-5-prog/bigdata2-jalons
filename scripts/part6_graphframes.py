"""Partie 6 - etape 2 : analyse avec GraphFrames (PySpark).

    docker compose exec jupyter python3 /workspace/scripts/part6_graphframes.py

Lit lake/silver/graph_input/{vertices,edges} ; ecrit lake/gold/graph_analysis/ (separe par tenant) et
results/ (image du sous-graphe, metriques JSON pour le tableau de bord Next.js).
"""
import json
import os
import time

from pyspark.sql import functions as F

from common import GRAPHFRAMES_PKG, LAKE, RESULTS_DIR, get_spark, record_timing

BASE = os.getenv("GRAPH_BASE", LAKE)
OUT = f"{BASE}/gold/graph_analysis"

# Seuils explicites des regles d'alerte
MAX_ROLES = 3            # un utilisateur avec plus de 3 roles est signale
HOT_SHARE = 0.5          # une ressource consultee par plus de 50 % des utilisateurs du tenant est signalee

if BASE.startswith("s3a"):
    spark = get_spark("Projet-BigData2-Partie6-GraphFrames", packages=[GRAPHFRAMES_PKG],
                      cores_max=2, shuffle_partitions=4)
else:  # essai hors cluster
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "4").getOrCreate()
from graphframes import GraphFrame  # noqa: E402  (le jar apporte le module Python)

v = spark.read.parquet(f"{BASE}/silver/graph_input/vertices")
e = spark.read.parquet(f"{BASE}/silver/graph_input/edges")
g = GraphFrame(v, e)        # vertices : colonne id ; edges : colonnes src, dst
tenants = sorted(r[0] for r in v.select("tenant_id").distinct().collect())

# ---------------------------------------------------------------- 1. Controles par tenant
print("\n=== Sommets par tenant et par type ===")
v.groupBy("tenant_id", "type").count().orderBy("tenant_id", "type").show()
print("=== Aretes par tenant (tenant de la source) et par relation ===")
e.groupBy("tenant_id", "relationship").count().orderBy("tenant_id", "relationship").show()

cross = (g.triplets.filter(F.col("src.tenant_id") != F.col("dst.tenant_id"))
         .select(F.col("src.id").alias("src"), F.col("dst.id").alias("dst"),
                 F.col("edge.relationship").alias("relationship"),
                 F.col("src.tenant_id").alias("tenant_src"), F.col("dst.tenant_id").alias("tenant_dst")))
n_cross = cross.count()
print(f"=== Relations inter-tenant detectees : {n_cross} ===")
cross.show(truncate=False)

# ---------------------------------------------------------------- 2. Motifs utilisateur -> role -> ressource
t0 = time.time()
paths = (g.find("(u)-[e1]->(r); (r)-[e2]->(res)")
         .filter("u.type = 'USER' AND e1.relationship = 'HAS_ROLE' AND r.type = 'ROLE' "
                 "AND e2.relationship = 'CAN_ACCESS' AND res.type = 'RESOURCE'"))
motif_counts = (paths.groupBy(F.col("u.tenant_id").alias("tenant_id"))
                .agg(F.count("*").alias("chaines_user_role_resource"),
                     F.countDistinct("u.id").alias("utilisateurs"),
                     F.countDistinct("res.id").alias("ressources_atteignables")))
print("=== Motif (utilisateur)-[HAS_ROLE]->(role)-[CAN_ACCESS]->(ressource) ===")
motif_counts.orderBy("tenant_id").show()
paths.select(F.col("u.id").alias("user"), F.col("r.name").alias("role"), F.col("res.id").alias("ressource")) \
     .show(8, truncate=False)
authorised = paths.select(F.col("u.id").alias("src"), F.col("res.id").alias("dst")).distinct()

# ---------------------------------------------------------------- 3. Degres
roles_per_user = (GraphFrame(v, e.filter("relationship = 'HAS_ROLE'")).outDegrees
                  .withColumnRenamed("outDegree", "nb_roles"))
access_per_res = (GraphFrame(v, e.filter("relationship = 'ACCESSED'")).inDegrees
                  .withColumnRenamed("inDegree", "nb_acces"))
users = v.filter("type = 'USER'")
n_users = users.groupBy("tenant_id").agg(F.count("*").alias("n_users"))

print("=== Utilisateurs cumulant le plus de roles ===")
(roles_per_user.join(v.select("id", "tenant_id"), "id").orderBy(F.desc("nb_roles")).show(5, False))
print("=== Ressources les plus consultees ===")
(access_per_res.join(v.select("id", "tenant_id"), "id").orderBy(F.desc("nb_acces")).show(5, False))

# Degres complets par tenant (sous-graphe interne), utilises pour la comparaison avec GraphX
deg_frames = []
for t in tenants:
    vt = v.filter(F.col("tenant_id") == t)
    et = e.filter(F.col("src").startswith(f"{t}:") & F.col("dst").startswith(f"{t}:"))
    gt = GraphFrame(vt, et)
    d = (gt.degrees.join(gt.inDegrees, "id", "outer").join(gt.outDegrees, "id", "outer")
         .na.fill(0).withColumn("tenant_id", F.lit(t)))
    deg_frames.append(d)
degrees = deg_frames[0]
for d in deg_frames[1:]:
    degrees = degrees.unionByName(d)
degrees = (degrees.withColumnRenamed("degree", "degree").withColumnRenamed("inDegree", "in_degree")
           .withColumnRenamed("outDegree", "out_degree")).cache()
n_deg = degrees.count()
t_gf = time.time() - t0
record_timing("part6_graphframes_s", t_gf)
print(f"Degres calcules pour {n_deg} sommets en {t_gf:.2f}s (motifs + degres)")

# ---------------------------------------------------------------- 4. Anomalies (seuils explicites)
rule_roles = (roles_per_user.filter(F.col("nb_roles") > MAX_ROLES)
              .join(v.select("id", "tenant_id", "type"), "id")
              .select("tenant_id", F.col("id").alias("entity_id"), F.col("type").alias("entity_type"),
                      F.lit("ROLES_CUMULES").alias("rule"), F.col("nb_roles").cast("double").alias("value"),
                      F.lit(float(MAX_ROLES)).alias("threshold"),
                      F.lit("Utilisateur avec plus de roles que le seuil").alias("explanation")))
rule_hot = (access_per_res.join(v.select("id", "tenant_id", "type"), "id").join(n_users, "tenant_id")
            .withColumn("share", F.col("nb_acces") / F.col("n_users"))
            .filter(F.col("share") > HOT_SHARE)
            .select("tenant_id", F.col("id").alias("entity_id"), F.col("type").alias("entity_type"),
                    F.lit("RESSOURCE_TRES_ACCESSIBLE").alias("rule"),
                    F.round("share", 2).alias("value"), F.lit(HOT_SHARE).alias("threshold"),
                    F.lit("Part des utilisateurs du tenant ayant consulte la ressource").alias("explanation")))
rule_cross = (cross.select(F.col("tenant_src").alias("tenant_id"),
                           F.concat_ws(" -> ", "src", "dst").alias("entity_id"),
                           F.lit("EDGE").alias("entity_type"), F.lit("LIEN_INTER_TENANT").alias("rule"),
                           F.lit(1.0).alias("value"), F.lit(0.0).alias("threshold"),
                           F.lit("Relation entre deux tenants : isolation violee").alias("explanation")))
# acces non justifie par un role (hors inter-tenant, deja signale)
acc = e.filter("relationship = 'ACCESSED'").filter(F.col("src").substr(1, 3) == F.col("dst").substr(1, 3))
rule_unauth = (acc.join(authorised, ["src", "dst"], "left_anti")
               .select("tenant_id", F.concat_ws(" -> ", "src", "dst").alias("entity_id"),
                       F.lit("EDGE").alias("entity_type"), F.lit("ACCES_SANS_ROLE").alias("rule"),
                       F.lit(1.0).alias("value"), F.lit(0.0).alias("threshold"),
                       F.lit("Acces observe sans chemin utilisateur-role-ressource").alias("explanation")))
anomalies = rule_roles.unionByName(rule_hot).unionByName(rule_cross).unionByName(rule_unauth).cache()
print("=== Anomalies detectees (regles a seuils explicites) ===")
anomalies.orderBy("tenant_id", "rule").show(30, truncate=False)

# ---------------------------------------------------------------- 5. Exports Parquet separes par tenant
for name, df in (("anomalies", anomalies), ("graphframes_degrees", degrees), ("motifs", motif_counts)):
    df.write.mode("overwrite").partitionBy("tenant_id").parquet(f"{OUT}/{name}")
print("Exports Parquet ecrits dans", OUT)

# ---------------------------------------------------------------- 6. Visualisation + metriques pour le tableau de bord
os.makedirs(RESULTS_DIR if BASE.startswith("s3a") else "/tmp", exist_ok=True)
rdir = RESULTS_DIR if BASE.startswith("s3a") else "/tmp"
summary = {
    "tenants": tenants,
    "inter_tenant_links": n_cross,
    "thresholds": {"max_roles": MAX_ROLES, "hot_share": HOT_SHARE},
    "vertices": {r["tenant_id"] + "|" + r["type"]: r["count"] for r in v.groupBy("tenant_id", "type").count().collect()},
    "anomalies": [r.asDict() for r in anomalies.orderBy("tenant_id", "rule").collect()],
    "motifs": [r.asDict() for r in motif_counts.collect()],
}
with open(f"{rdir}/part6_dashboard_metrics.json", "w") as f:
    json.dump(summary, f, indent=2, ensure_ascii=False, default=str)

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import networkx as nx

    focus = "T1:U-007"
    roles_f = [r["dst"] for r in e.filter((F.col("src") == focus) & (F.col("relationship") == "HAS_ROLE")).collect()]
    res_f = [r["dst"] for r in e.filter(F.col("src").isin(roles_f) & (F.col("relationship") == "CAN_ACCESS")
                                         ).select("dst").distinct().limit(10).collect()]
    keep = [focus] + roles_f + res_f
    sub = e.filter(F.col("src").isin(keep) & F.col("dst").isin(keep)).collect()
    G = nx.DiGraph()
    for r in sub:
        G.add_edge(r["src"], r["dst"], rel=r["relationship"])
    colors = {"USER": "#e4572e", "ROLE": "#29335c", "RESOURCE": "#76b041"}
    vtype = {r["id"]: r["type"] for r in v.filter(F.col("id").isin(list(G.nodes))).collect()}
    pos = nx.spring_layout(G, seed=3, k=0.9)
    plt.figure(figsize=(11, 7))
    nx.draw_networkx_nodes(G, pos, node_color=[colors[vtype[n]] for n in G.nodes], node_size=1500)
    nx.draw_networkx_edges(G, pos, arrows=True, alpha=0.35, arrowsize=10, node_size=1500)
    nx.draw_networkx_labels(G, pos, labels={n: n.split(":")[1].replace("ROLE-", "").replace("RES-", "R-") for n in G.nodes}, font_size=7, font_color="white")
    plt.title("Tenant T1 : utilisateur U-007 (rouge), ses roles (bleu), ressources atteignables (vert)")
    plt.axis("off")
    plt.savefig(f"{rdir}/part6_subgraph_T1.png", dpi=140, bbox_inches="tight")
    print("Image du sous-graphe :", f"{rdir}/part6_subgraph_T1.png")
except ImportError as ex:
    print("Visualisation ignoree (module manquant) :", ex)

spark.stop()
