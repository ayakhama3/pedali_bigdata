import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD

/** GraphX sur les exports GraphFrames : mêmes sommets et arêtes que la partie PySpark. */
object GraphXAnalysis {
  def main(args: Array[String]): Unit = {
    require(args.length >= 2, "usage: GraphXAnalysis <vertices-parquet> <edges-parquet> [output-dir]")
    val spark = SparkSession.builder.appName("Pedali-GraphX-Analysis").getOrCreate()
    import spark.implicits._
    val vs = spark.read.parquet(args(0)).select("id", "city", "zone_type", "capacity").distinct()
    val es = spark.read.parquet(args(1)).select("src", "dst", "trips", "avg_duration_s", "avg_distance_km", "period")
    val idMap = vs.select("id").distinct().rdd.map(_.getString(0)).sortBy(identity).zipWithIndex()
      .map { case (s, id) => (s, id) }.toDF("id", "vid").cache()
    idMap.count() // Fixe le même mapping pour vertices, edges et exports de métriques.
    val vertices: RDD[(VertexId, (String, String))] = vs.join(idMap, "id").select("vid", "id", "city").rdd.map { r =>
      (r.getAs[Long]("vid"), (r.getAs[String]("id"), r.getAs[String]("city")))
    }
    val srcIds = idMap.select(col("id").alias("src"), col("vid").alias("srcId"))
    val dstIds = idMap.select(col("id").alias("dst"), col("vid").alias("dstId"))
    val edges: RDD[Edge[(Long, Double, Double, String)]] = es.join(srcIds, "src").join(dstIds, "dst").rdd.map { r =>
      Edge(r.getAs[Long]("srcId"), r.getAs[Long]("dstId"),
        (r.getAs[Long]("trips"), Option(r.getAs[java.lang.Double]("avg_duration_s")).fold(0.0)(_.doubleValue),
         Option(r.getAs[java.lang.Double]("avg_distance_km")).fold(0.0)(_.doubleValue), r.getAs[String]("period")))
    }
    val graph = Graph(vertices, edges).cache()
    val out = if (args.length > 2) args(2) else "s3a://lake/gold/graph_analysis/graphx"
    val mapping = idMap.select(col("vid").alias("vertexId"), col("id"))
    graph.inDegrees.toDF("vertexId", "inDegree").join(mapping, "vertexId").write.mode("overwrite").parquet(s"$out/inDegrees")
    graph.outDegrees.toDF("vertexId", "outDegree").join(mapping, "vertexId").write.mode("overwrite").parquet(s"$out/outDegrees")
    graph.degrees.toDF("vertexId", "degree").join(mapping, "vertexId").write.mode("overwrite").parquet(s"$out/degrees")
    val pr = graph.pageRank(0.0001).vertices.map { case (id, score) => (id, score) }.toDF("vertexId", "pagerank").join(mapping, "vertexId")
    pr.write.mode("overwrite").parquet(s"$out/pagerank")
    graph.connectedComponents().vertices.map { case (id, component) => (id, component) }
      .toDF("vertexId", "component").join(mapping, "vertexId").write.mode("overwrite").parquet(s"$out/components")
    val landmarks = idMap.filter(col("id").isin("S-CAS-001", "S-RAB-001", "S-MAR-001", "S-TNG-001"))
      .select("vid").as[Long].collect()
    if (landmarks.nonEmpty) {
      val paths = org.apache.spark.graphx.lib.ShortestPaths.run(graph, landmarks).vertices.map { case (id, distances) => (id, distances.toSeq.map { case (k,v) => s"$k:$v" }.mkString(",")) }
      paths.toDF("vertexId", "distances").join(mapping, "vertexId").write.mode("overwrite").parquet(s"$out/shortestPaths")
    }
    spark.stop()
  }
}
GraphXAnalysis.main(Array("s3a://lake/gold/graph_analysis/history50k/vertices/","s3a://lake/gold/graph_analysis/history50k/edges/","s3a://lake/gold/graph_analysis/history50k/graphx/"))
System.exit(0)
