"""
Partie 2 - Traitement batch avec SparkCore (RDD) sur lake/bronze/history/orders_history.jsonl.

Lancement : spark-submit /workspace/jobs/part2_rdd.py   (HOLD_UI=1 pour garder l'UI :4040 ouverte)
"""
import json
from operator import add

from common import HISTORY_PATH, RESTAURANTS_PATH, bench, get_spark, hold_ui, rows_to_markdown, save_json, save_text, timed

spark = get_spark("P2-rdd-batch")
sc = spark.sparkContext
t = {}

with timed("total_rdd", t):
    # 1. Chargement + parsing (transformations : lazy, rien n'est encore execute)
    raw = sc.textFile(HISTORY_PATH)
    orders = raw.map(json.loads)

    # Dedoublonnage (~2 % de doublons order_id+status) : on garde une occurrence par cle
    dedup = (orders.map(lambda o: ((o["order_id"], o["status"]), o))
                   .reduceByKey(lambda a, b: a)
                   .values())

    # 2. filter : commandes livrees
    delivered = dedup.filter(lambda o: o["status"] == "DELIVERED").cache()

    # 3. map + reduceByKey : CA total par ville
    ca_city = delivered.map(lambda o: (o["city"], o["amount_mad"])).reduceByKey(add)

    # 4. Panier moyen par ville en un seul passage : (somme, nombre) avec aggregateByKey
    basket = (delivered.map(lambda o: (o["city"], o["amount_mad"]))
                       .aggregateByKey((0.0, 0),
                                       lambda acc, v: (acc[0] + v, acc[1] + 1),       # dans une partition
                                       lambda a, b: (a[0] + b[0], a[1] + b[1]))       # entre partitions
                       .mapValues(lambda s: (round(s[0], 2), s[1], round(s[0] / s[1], 2))))

    # 5. Top 5 restaurants par nombre de commandes livrees
    per_resto = delivered.map(lambda o: (o["restaurant_id"], 1)).reduceByKey(add)

    # ---- actions : declenchent les jobs
    n_raw = raw.count()
    n_dedup = dedup.count()
    city_rows = sorted(basket.collect(), key=lambda kv: -kv[1][0])
    ca_check = dict(bench("ca_par_ville_seul", ca_city.collect, t))
    top5 = per_resto.takeOrdered(5, key=lambda kv: -kv[1])

names = dict(sc.textFile(RESTAURANTS_PATH).map(json.loads).map(lambda r: (r["restaurant_id"], f"{r['name']} ({r['city']})")).collect())

# 6. Lineage
lineage = basket.toDebugString().decode()
print("\n===== Lineage (toDebugString) de basket =====\n" + lineage)

ops = """Transformations (lazy) : textFile, map, reduceByKey, values, filter, cache, aggregateByKey, mapValues
Actions (declenchent un job) : count, collect, takeOrdered
"""

table_city = rows_to_markdown(["Ville", "CA (MAD)", "Commandes livrees", "Panier moyen (MAD)"],
                              [[c, s[0], s[1], s[2]] for c, s in city_rows])
table_top = rows_to_markdown(["Rang", "restaurant_id", "Nom", "Commandes livrees"],
                             [[i + 1, r, names.get(r, "?"), n] for i, (r, n) in enumerate(top5)])
summary = f"""# Partie 2 - Resultats RDD

Lignes lues : {n_raw} - apres dedoublonnage (order_id, status) : {n_dedup} ({n_raw - n_dedup} doublons retires)

## CA et panier moyen par ville (DELIVERED)
{table_city}
## Top 5 restaurants
{table_top}
## Transformations / actions
{ops}
## Lineage
```
{lineage}
```
## Temps
{t}
"""
print(summary)
save_text("part2_results.md", summary)
save_json("part2_timings.json", t)
assert all(abs(ca_check[c] - s[0]) < 1 for c, s in city_rows)
hold_ui(spark)
spark.stop()
