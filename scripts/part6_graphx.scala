// Partie 6 - etape 3 : analyse avec GraphX (Scala, API RDD).
//
// Lancement depuis le conteneur Jupyter :  sh /workspace/scripts/run_graphx.sh
// (equivaut a spark-shell -i part6_graphx.scala). Variables : GRAPH_BASE (defaut s3a://lake).
//
// Entree : lake/silver/graph_input/{vertices,edges} (Parquet, ecrits par part6_prepare.py)
// Sortie : lake/gold/graph_analysis/graphx_metrics (Parquet partitionne par tenant_id)

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import spark.implicits._

val base = sys.env.getOrElse("GRAPH_BASE", "s3a://lake")
val resultsDir = sys.env.getOrElse("RESULTS_DIR", "/workspace/results")
val t0 = System.nanoTime()

val vdf = spark.read.parquet(s"$base/silver/graph_input/vertices")
val edf = spark.read.parquet(s"$base/silver/graph_input/edges")

// 1. Un VertexId numerique unique (Long) par sommet : GraphX n'accepte pas les identifiants texte
val indexed: RDD[(VertexId, (String, String, String))] = vdf.rdd.zipWithIndex().map {
  case (r, idx) => (idx, (r.getAs[String]("id"), r.getAs[String]("tenant_id"), r.getAs[String]("type")))
}
val idMap: RDD[(String, VertexId)] = indexed.map { case (idx, (id, _, _)) => (id, idx) }

// 2. Aretes : on remplace les identifiants texte (src, dst) par les VertexId
val edges: RDD[Edge[String]] = edf.rdd
  .map(r => (r.getAs[String]("src"), (r.getAs[String]("dst"), r.getAs[String]("relationship"))))
  .join(idMap)
  .map { case (_, ((dst, rel), srcId)) => (dst, (srcId, rel)) }
  .join(idMap)
  .map { case (_, ((srcId, rel), dstId)) => Edge(srcId, dstId, rel) }

val graph: Graph[(String, String, String), String] = Graph(indexed, edges)
println(s"=== Graphe complet : ${graph.numVertices} sommets, ${graph.numEdges} aretes ===")

// 3. Controle d'isolation : aretes dont les deux extremites sont dans des tenants differents
val crossTenant = graph.triplets.filter(t => t.srcAttr._2 != t.dstAttr._2)
println(s"=== Relations inter-tenant : ${crossTenant.count()} ===")
crossTenant.map(t => s"${t.srcAttr._1} -[${t.attr}]-> ${t.dstAttr._1}").collect().foreach(println)

// 4. Un graphe par tenant : subgraph retire les sommets des autres tenants et leurs aretes
val tenants = vdf.select("tenant_id").distinct().as[String].collect().sorted
val perTenant = tenants.map { t =>
  val sub = graph.subgraph(vpred = (_, attr) => attr._2 == t).cache()
  val degrees = sub.degrees
  val inDeg = sub.inDegrees
  val outDeg = sub.outDegrees
  val components = sub.connectedComponents().vertices
  val pageRank = sub.pageRank(0.0001).vertices

  val nodes = sub.vertices.map { case (vid, (id, ten, typ)) => (vid, id, ten, typ) }
    .toDF("vid", "id", "tenant_id", "type")
  val table = nodes
    .join(degrees.toDF("vid", "degree"), Seq("vid"), "left")
    .join(inDeg.toDF("vid", "in_degree"), Seq("vid"), "left")
    .join(outDeg.toDF("vid", "out_degree"), Seq("vid"), "left")
    .join(components.toDF("vid", "component"), Seq("vid"), "left")
    .join(pageRank.toDF("vid", "pagerank"), Seq("vid"), "left")
    .na.fill(0, Seq("degree", "in_degree", "out_degree"))
    .drop("vid")
    .cache()

  val nComp = table.select("component").distinct().count()
  println(s"--- Tenant $t : ${sub.numVertices} sommets, ${sub.numEdges} aretes, $nComp composante(s) connexe(s)")
  println("    Top 3 PageRank (indicateur de structure, pas une preuve d'acces frauduleux) :")
  table.orderBy($"pagerank".desc).select("id", "type", "pagerank", "degree").limit(3).collect()
    .foreach(r => println(s"    ${r.getString(0)}  ${r.getString(1)}  pr=${f"${r.getDouble(2)}%.4f"}  degree=${r.getInt(3)}"))
  table
}

val all = perTenant.reduce(_ union _)
all.write.mode("overwrite").partitionBy("tenant_id").parquet(s"$base/gold/graph_analysis/graphx_metrics")
println(s"Export Parquet : $base/gold/graph_analysis/graphx_metrics (${all.count()} sommets)")

val seconds = (System.nanoTime() - t0) / 1e9
println(f"Temps GraphX : $seconds%.2f s")
val pw = new java.io.PrintWriter(s"$resultsDir/part6_graphx_timing.json")
pw.write(s"""{"part6_graphx_s": ${"%.3f".format(seconds)}}""")
pw.close()

System.exit(0)
