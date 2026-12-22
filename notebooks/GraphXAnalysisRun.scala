// GraphX sur les tables exportées par 06_partie6_graphframes.ipynb (mêmes sommets, mêmes arêtes).
// Lancement (spark-shell fournit `spark`) : voir README, section GraphX.
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._

object GraphXAnalysis {
  val base = "s3a://lake/gold/graph_analysis"

  def chrono[T](nom: String)(f: => T): (T, Double) = {
    val t0 = System.nanoTime; val r = f; val s = (System.nanoTime - t0) / 1e9
    println(f"[chrono] $nom%-22s $s%.2f s"); (r, s)
  }

  def run(spark: org.apache.spark.sql.SparkSession): Unit = {
    import spark.implicits._
    val stations = spark.read.parquet(s"$base/vertices").select("id", "city", "zone_type", "capacity")
    val paires = spark.read.parquet(s"$base/edges").select("src", "dst", "trips")

    // VertexId Long unique : rang de la station dans l'ordre alphabétique (stable d'une exécution à l'autre)
    val ids = stations.select("id").as[String].rdd.sortBy(identity).zipWithIndex().collectAsMap()
    val bIds = spark.sparkContext.broadcast(ids)
    val verticesRDD: RDD[(VertexId, (String, String))] =
      stations.select("id", "city").as[(String, String)].rdd.map { case (id, city) => (bIds.value(id), (id, city)) }
    val edgesRDD: RDD[Edge[Long]] =
      paires.as[(String, String, Long)].rdd.map { case (s, d, n) => Edge(bIds.value(s), bIds.value(d), n) }

    val graph = Graph(verticesRDD, edgesRDD).cache()
    println(s"\n=== Graph : ${graph.numVertices} sommets, ${graph.numEdges} arêtes ===")

    val (deg, tDeg) = chrono("degrees") {
      val d = graph.inDegrees.fullOuterJoin(graph.outDegrees)
        .map { case (v, (i, o)) => (v, i.getOrElse(0), o.getOrElse(0)) }.cache(); d.count(); d }
    val (pr, tPr) = chrono("pageRank tol=0.0001") { val p = graph.pageRank(0.0001).vertices.cache(); p.count(); p }
    val (cc, _) = chrono("connectedComponents") { val c = graph.connectedComponents().vertices.cache(); c.count(); c }

    // Deux stations de référence par ville : les gares principales
    val gares = Seq("S-CAS-001", "S-CAS-002", "S-RAB-001", "S-RAB-002", "S-MAR-001", "S-MAR-008", "S-TNG-001", "S-TNG-007")
      .filter(ids.contains)
    val (sp, _) = chrono("ShortestPaths") {
      val p = ShortestPaths.run(graph, gares.map(ids)).vertices.cache(); p.count(); p }

    val noms = verticesRDD.map { case (v, (id, city)) => (v, id, city) }.toDF("vertexId", "id", "city")
    val prDF = pr.toDF("vertexId", "pagerank").join(noms, "vertexId")
    val degDF = deg.toDF("vertexId", "inDegree", "outDegree").join(noms, "vertexId")
    val ccDF = cc.toDF("vertexId", "component").join(noms, "vertexId")
    val nomGare = gares.map(g => ids(g) -> g).toMap
    val spDF = sp.flatMap { case (v, m) => m.map { case (g, d) => (v, nomGare(g), d) } }
      .toDF("vertexId", "gare", "distance").join(noms, "vertexId")

    println("\n=== PageRank GraphX : top 10 ===")
    prDF.orderBy(desc("pagerank")).select("id", "city", "vertexId", "pagerank").show(10, false)
    println("=== Degrés : top 5 ===")
    degDF.withColumn("degree", col("inDegree") + col("outDegree")).orderBy(desc("degree")).select("id", "inDegree", "outDegree", "degree").show(5, false)
    println("=== Composantes connexes ===")
    ccDF.groupBy("component").agg(count("*").as("stations"), concat_ws(",", collect_set("city")).as("villes")).orderBy("component").show(10, false)
    println("=== Plus courts chemins vers les gares (nombre de trajets) ===")
    spDF.groupBy("gare").agg(count("*").as("stations_reliees"), round(avg("distance"), 2).as("distance_moy"), max("distance").as("distance_max")).orderBy("gare").show(false)

    prDF.write.mode("overwrite").parquet(s"$base/graphx/pagerank")
    degDF.write.mode("overwrite").parquet(s"$base/graphx/degrees")
    ccDF.write.mode("overwrite").parquet(s"$base/graphx/components")
    spDF.write.mode("overwrite").parquet(s"$base/graphx/shortest_paths")
    Seq(("degres", tDeg), ("pagerank", tPr)).toDF("algo", "secondes").coalesce(1).write.mode("overwrite").parquet(s"$base/graphx/timings")
    println("Exports GraphX OK")
  }
}
GraphXAnalysis.run(spark)
System.exit(0)
