"""Partie 6 - Comparaison des degres GraphFrames vs GraphX sur les memes sous-graphes de tenant."""
import sys

sys.path.insert(0, "/workspace/jobs")
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, df_to_markdown, get_spark, load_json, rows_to_markdown, save_text  # noqa: E402

spark = get_spark("P6-compare-degrees")
GA = f"{LAKE}/gold/graph_analysis"
gf = spark.read.parquet(f"{GA}/gf_degrees_tenant").select(
    "tenant_id", "id", F.col("degree").alias("gf_degree"), F.col("inDegree").alias("gf_in"), F.col("outDegree").alias("gf_out"))
gx = spark.read.parquet(f"{GA}/graphx_metrics").select(
    "tenant_id", "id", "vtype", F.col("degree").alias("gx_degree"), F.col("inDegree").alias("gx_in"),
    F.col("outDegree").alias("gx_out"), "component", "pagerank")

cmp = (gx.join(gf, ["tenant_id", "id"], "left")
       .fillna(0, ["gf_degree", "gf_in", "gf_out"])
       .withColumn("same", (F.col("gf_degree") == F.col("gx_degree")) & (F.col("gf_in") == F.col("gx_in"))
                   & (F.col("gf_out") == F.col("gx_out"))))
summary = cmp.groupBy("tenant_id").agg(
    F.count("*").alias("sommets_graphx"),
    F.sum(F.when(F.col("gx_degree") > 0, 1).otherwise(0)).alias("degre_non_nul"),
    F.sum(F.col("same").cast("int")).alias("degres_identiques"),
    F.sum((~F.col("same")).cast("int")).alias("differences")).orderBy("tenant_id")

t_gf = load_json("part6_graphframes_timings.json", {})
text = f"""# Partie 6 - Comparaison des degres GraphFrames / GraphX (sous-graphes par tenant)

{df_to_markdown(summary)}
Echantillon (sommets les plus connectes) :
{df_to_markdown(cmp.orderBy(F.desc("gx_degree")).select("tenant_id", "id", "vtype", "gf_degree", "gx_degree", "gf_in", "gx_in", "gf_out", "gx_out", "pagerank"), 12)}
Remarques :
- GraphFrames `degrees` n'emet aucune ligne pour un sommet isole ; GraphX `degrees` non plus (VertexRDD creux).
  Les deux sont completes a 0 ici, d'ou l'egalite attendue.
- Les aretes inter-tenant sont exclues des deux cotes (filterVertices / subgraph), ce qui garantit l'isolation.

Temps GraphFrames (s) :
{rows_to_markdown(["mesure", "s"], [[k, v] for k, v in t_gf.items()])}
Temps GraphX : voir results/part6_graphx.md
"""
print(text)
save_text("part6_degree_comparison.md", text)
spark.stop()
