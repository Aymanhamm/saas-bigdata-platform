"""
Partie 3 - Spark SQL et DataFrames : schema explicite, SQL, jointure, UDF vs when/otherwise,
Parquet partitionne, explain(True) et comparaison des temps avec la Partie 2.
"""
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from common import (HISTORY_PATH, LAKE, ORDER_SCHEMA, RESTAURANT_SCHEMA, RESTAURANTS_PATH, df_to_markdown,
                    explain_string, get_spark, hold_ui, load_json, rows_to_markdown, save_json, save_text, timed, bench)

spark = get_spark("P3-sql-dataframes")
t = {}

# 1. Lecture avec schema explicite (pas d'inference => pas de passe supplementaire sur les donnees)
orders_raw = spark.read.schema(ORDER_SCHEMA).json(HISTORY_PATH)
restaurants = spark.read.schema(RESTAURANT_SCHEMA).json(RESTAURANTS_PATH)
orders = orders_raw.dropDuplicates(["order_id", "status"]).cache()
print("Lignes brutes:", orders_raw.count(), "| apres dedoublonnage:", orders.count())
orders.printSchema()

delivered = orders.filter(F.col("status") == "DELIVERED")

# 2a. CA par ville - API DataFrame
ca_df = (delivered.groupBy("city")
         .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
              F.count("*").alias("nb_livrees"),
              F.round(F.avg("amount_mad"), 2).alias("panier_moyen"))
         .orderBy(F.desc("ca_mad")))
ca_df_rows = bench("ca_ville_dataframe", ca_df.collect, t)

# 2b. Meme calcul en SQL
orders.createOrReplaceTempView("orders")
restaurants.createOrReplaceTempView("restaurants")
ca_sql = spark.sql("""
        SELECT city, ROUND(SUM(amount_mad), 2) AS ca_mad, COUNT(*) AS nb_livrees,
               ROUND(AVG(amount_mad), 2) AS panier_moyen
        FROM orders WHERE status = 'DELIVERED'
        GROUP BY city ORDER BY ca_mad DESC""")
ca_sql_rows = bench("ca_ville_sql", ca_sql.collect, t)
assert [r.ca_mad for r in ca_df_rows] == [r.ca_mad for r in ca_sql_rows]

# 3. Jointure avec le referentiel : CA par categorie et par ville
joined = delivered.join(restaurants.select("restaurant_id", "name", "category"), "restaurant_id")
ca_cat = (joined.groupBy("city", "category")
          .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"), F.count("*").alias("nb"))
          .orderBy("city", F.desc("ca_mad")))
bench("ca_categorie_ville_join", ca_cat.collect, t)
ca_cat_md = df_to_markdown(ca_cat, 60)

# 4. UDF Python vs expression native when/otherwise
@F.udf(returnType=StringType())
def distance_band_udf(d):
    if d is None:
        return None
    if d < 2:
        return "court"
    if d <= 5:
        return "moyen"
    return "long"


def distance_band_native(col):
    return (F.when(col < 2, "court")
             .when(col <= 5, "moyen")
             .when(col.isNotNull(), "long"))


big = orders_raw.unionByName(orders_raw).unionByName(orders_raw)   # ~150k lignes pour une mesure plus stable
for label, expr in [("udf_python", distance_band_udf(F.col("distance_km"))),
                    ("when_otherwise", distance_band_native(F.col("distance_km")))]:
    df = big.withColumn("distance_band", expr)
    bench(f"distance_band_{label}", lambda: df.write.format("noop").mode("overwrite").save(), t)
explain_udf = explain_string(big.withColumn("distance_band", distance_band_udf(F.col("distance_km"))), "formatted")

bands = (orders.withColumn("distance_band", distance_band_native(F.col("distance_km")))
         .groupBy("distance_band").count().orderBy("distance_band"))
bands_md = df_to_markdown(bands)

# 5. Ecriture Silver en Parquet partitionne par ville
silver = (orders.withColumn("distance_band", distance_band_native(F.col("distance_km")))
          .withColumn("date", F.to_date("event_time")))
with timed("ecriture_parquet_silver", t):
    silver.write.mode("overwrite").partitionBy("city").parquet(f"{LAKE}/silver/orders_history/")
print("Silver ecrit dans", f"{LAKE}/silver/orders_history/")

# 6. explain(True) sur la jointure : plans logique / optimise (Catalyst) / physique
explain_broadcast = explain_string(joined, "extended")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")          # force un SortMergeJoin pour comparer
joined_smj = delivered.join(restaurants.select("restaurant_id", "name", "category"), "restaurant_id")
explain_smj = explain_string(joined_smj, "extended")
smj_q = (joined_smj.groupBy("city", "category")
         .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"), F.count("*").alias("nb"))
         .orderBy("city", F.desc("ca_mad")))
bench("ca_categorie_ville_sortmergejoin", smj_q.collect, t)
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
print(explain_broadcast)
save_text("part3_explain_join.txt",
          "===== explain(True) - jointure par defaut (restaurants < 10 Mo => broadcast) =====\n"
          + explain_broadcast
          + "\n\n===== explain(True) - autoBroadcastJoinThreshold=-1 (SortMergeJoin) =====\n" + explain_smj
          + "\n\n===== explain('formatted') - UDF Python (noter BatchEvalPython) =====\n" + explain_udf)

# 7. Comparaison des temps avec la Partie 2
p2 = load_json("part2_timings.json", {})
cmp_rows = [["CA par ville (RDD, reduceByKey)", p2.get("ca_par_ville_seul", "n/a")],
            ["CA par ville (DataFrame)", t["ca_ville_dataframe"]],
            ["CA par ville (SQL)", t["ca_ville_sql"]],
            ["CA categorie x ville (BroadcastHashJoin)", t["ca_categorie_ville_join"]],
            ["CA categorie x ville (SortMergeJoin)", t["ca_categorie_ville_sortmergejoin"]],
            ["distance_band UDF Python (150k lignes)", t["distance_band_udf_python"]],
            ["distance_band when/otherwise (150k lignes)", t["distance_band_when_otherwise"]],
            ["Pipeline RDD complet (Partie 2)", p2.get("total_rdd", "n/a")]]

summary = f"""# Partie 3 - Resultats Spark SQL / DataFrames

## CA par ville (DataFrame = SQL)
{rows_to_markdown(["Ville", "CA (MAD)", "Livrees", "Panier moyen"], [list(r) for r in ca_df_rows])}
## CA par categorie et ville
{ca_cat_md}
## Repartition distance_band
{bands_md}
## Temps mesures (s)
{rows_to_markdown(["Mesure", "Temps (s)"], cmp_rows)}
"""
print(summary)
save_text("part3_results.md", summary)
save_json("part3_timings.json", t)
hold_ui(spark)
spark.stop()
