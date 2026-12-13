// Partie 6 - Analyse GraphX (Scala / RDD) du meme graphe multi-tenant.
//
// Lancement (dans le conteneur jupyter, apres graphframes_analysis.py qui exporte les Parquet) :
//   spark-shell --master spark://spark-master:7077 --conf spark.ui.showConsoleProgress=false -i /workspace/graph/graphx_analysis.scala
//
// Entree  : lake/silver/graph/{vertices,edges}  (Parquet)
// Sorties : lake/gold/graph_analysis/graphx_metrics/tenant_id=...   (degres, composante, pageRank)
//           lake/gold/graph_analysis/graphx_vertex_ids                (correspondance id texte -> VertexId Long)
//           /workspace/results/part6_graphx.md

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

val lake = sys.env.getOrElse("LAKE", "s3a://lake")
val ga = s"$lake/gold/graph_analysis"
val report = new StringBuilder("# Partie 6 - GraphX (Scala)\n\n")
val timings = new StringBuilder("\n## Temps GraphX\n")
def timeIt[T](label: String)(f: => T): T = {
  val t0 = System.nanoTime(); val r = f
  val s = (System.nanoTime() - t0) / 1e9
  println(f"[temps] $label: $s%.3f s"); timings.append(f"- $label : $s%.3f s\n"); r
}

val vDF = spark.read.parquet(s"$lake/silver/graph/vertices")
val eDF = spark.read.parquet(s"$lake/silver/graph/edges")

// 1. VertexId numerique unique et stable : rang de l'identifiant texte trie (zipWithIndex)
val idMap = vDF.select("id").distinct().orderBy("id").rdd.map(_.getString(0)).zipWithIndex()
  .map { case (s, i) => (s, i + 1L) }.toDF("id", "vid").cache()
idMap.write.mode("overwrite").parquet(s"$ga/graphx_vertex_ids")

// attribut de sommet : (id texte, tenant_id, type)
val vertices: RDD[(VertexId, (String, String, String))] =
  vDF.join(idMap, "id").select("vid", "id", "tenant_id", "type").rdd
    .map(r => (r.getLong(0), (r.getString(1), r.getString(2), r.getString(3))))

val src = idMap.withColumnRenamed("id", "src").withColumnRenamed("vid", "srcId")
val dst = idMap.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dstId")
val edges: RDD[Edge[String]] = eDF.join(src, "src").join(dst, "dst")
  .select("srcId", "dstId", "relationship").rdd
  .map(r => Edge(r.getLong(0), r.getLong(1), r.getString(2)))

val graph = Graph(vertices, edges).cache()
report.append(s"Graphe complet : ${graph.vertices.count()} sommets, ${graph.edges.count()} aretes\n\n")

// Controle d'isolation cote GraphX : triplets dont les deux extremites ont des tenants differents
val crossTriplets = graph.triplets.filter(t => t.srcAttr._2 != t.dstAttr._2)
  .map(t => s"${t.srcAttr._1} -[${t.attr}]-> ${t.dstAttr._1}").collect()
report.append(s"## Aretes inter-tenant (triplets) : ${crossTriplets.length}\n")
crossTriplets.foreach(s => report.append(s"- $s\n"))

// 2. Analyse par tenant : sous-graphe isole (subgraph ne garde que les aretes internes au tenant)
val tenants = vDF.select("tenant_id").distinct().collect().map(_.getString(0)).sorted
case class Metric(tenant_id: String, id: String, vid: Long, vtype: String, degree: Int, inDegree: Int,
                  outDegree: Int, component: Long, pagerank: Double)
// DataFrame (et non Dataset[Metric]) : relire une case class definie dans le REPL echoue a la deserialisation
var all: org.apache.spark.sql.DataFrame = null

report.append("\n## Metriques par tenant\n| tenant | sommets | aretes | composantes connexes | top pageRank |\n|---|---|---|---|---|\n")
for (tn <- tenants) {
  val sub = graph.subgraph(epred = t => t.srcAttr._2 == tn && t.dstAttr._2 == tn,
                           vpred = (_, attr) => attr._2 == tn).cache()
  val (deg, inD, outD) = timeIt(s"degrees $tn") {
    (sub.degrees.collectAsMap(), sub.inDegrees.collectAsMap(), sub.outDegrees.collectAsMap())
  }
  val cc = timeIt(s"connectedComponents $tn") { sub.connectedComponents().vertices.collectAsMap() }
  val pr = timeIt(s"pageRank $tn") { sub.pageRank(0.0001).vertices.collectAsMap() }
  val rows = sub.vertices.collect().map { case (vid, (id, t, ty)) =>
    Metric(t, id, vid, ty, deg.getOrElse(vid, 0), inD.getOrElse(vid, 0), outD.getOrElse(vid, 0),
           cc.getOrElse(vid, vid), pr.getOrElse(vid, 0.0))
  }
  val nComp = rows.map(_.component).distinct.length
  val top = rows.sortBy(-_.pagerank).take(3).map(m => f"${m.id.split(":", 2)(1)} (${m.pagerank}%.2f)").mkString(", ")
  report.append(s"| $tn | ${rows.length} | ${sub.edges.count()} | $nComp | $top |\n")
  val ds = spark.createDataset(rows.toSeq).toDF()
  all = if (all == null) ds else all.union(ds)
  sub.unpersist()
}

all.write.mode("overwrite").partitionBy("tenant_id").parquet(s"$ga/graphx_metrics")

report.append("\n## Composantes isolees (taille 1 ou 2) par tenant\n")
all.groupBy("tenant_id", "component").count().filter("count <= 2")
  .join(all.select("component", "id"), "component").orderBy("tenant_id", "id")
  .collect().foreach(r => report.append(s"- ${r.getAs[String]("tenant_id")} : ${r.getAs[String]("id")}\n"))

report.append("\n## Top 5 pageRank (tous tenants, calcule par tenant)\n")
all.orderBy(desc("pagerank")).limit(5).collect()
  .foreach(m => report.append(f"- ${m.getAs[String]("id")} (${m.getAs[String]("vtype")}) " +
    f"pageRank=${m.getAs[Double]("pagerank")}%.3f degre=${m.getAs[Int]("degree")}\n"))
report.append("\nNB : une forte centralite signale une position structurelle (role admin, ressource partagee), " +
  "pas une preuve d'acces frauduleux.\n")

Files.createDirectories(Paths.get("/workspace/results"))
report.append(timings.toString)
Files.write(Paths.get("/workspace/results/part6_graphx.md"), report.toString.getBytes(StandardCharsets.UTF_8))
println(report.toString)
System.exit(0)
