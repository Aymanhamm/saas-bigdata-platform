"""
Partie 5 - Pipeline de production Spark-Kafka : Bronze -> Silver (Parquet) -> Gold (Delta Lake).

  spark-submit /workspace/jobs/part5_pipeline.py            (Ctrl+C pour arreter ; relancer reprend au checkpoint)

Requetes demarrees :
  p5_silver            : dedoublonnage + enrichissement -> lake/silver/orders_clean/ (Parquet, city/date)
  p5_gold_tumbling     : fenetre tumbling 10 min (commandes, CA) -> lake/gold/kpi_city_10min/ (Delta)
  p5_gold_sliding      : fenetre sliding 10 min / 5 min (taux d'annulation) -> lake/gold/cancel_rate_sliding/ (Delta)
  p5_gold_sessions     : session_window 5 min par livreur -> lake/gold/courier_sessions/ (Delta)
  p5_live_console      : (option --console) vue console des KPI tumbling pour la demo
Offsets : le listener commit les offsets traites dans le consumer group Kafka "orders-pipeline"
          (Spark ne les commit pas lui-meme : la verite est dans le checkpoint).
"""
import argparse
import time

from pyspark.sql import functions as F

from common import LAKE, RESTAURANT_SCHEMA, RESTAURANTS_PATH, KAFKA_BOOTSTRAP, TOPIC, get_spark
from streaming_common import MetricsListener, kafka_stream, parse_orders, streaming_conf

ap = argparse.ArgumentParser()
ap.add_argument("--duration", type=int, default=0)
ap.add_argument("--trigger", default="30 seconds")
ap.add_argument("--console", action="store_true", help="ajoute une vue console des KPI (demo)")
ap.add_argument("--group", default="orders-pipeline")
a = ap.parse_args()

spark = get_spark("P5-production-pipeline", spark__cores__max="3", **streaming_conf("p5"))
CK = f"{LAKE}/checkpoints"


# ---------------------------------------------------------------- commit des offsets dans un consumer group
def make_offset_committer(group):
    try:
        from kafka import KafkaConsumer, TopicPartition
        from kafka.structs import OffsetAndMetadata
    except ImportError:
        print("kafka-python absent : pas de commit consumer group")
        return None
    consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, group_id=group, enable_auto_commit=False)

    def commit(progress):
        if progress.get("name") != "p5_silver" or not progress.get("numInputRows"):
            return
        end = progress["sources"][0]["endOffset"]
        end = end if isinstance(end, dict) else __import__("json").loads(end)
        offsets = {}
        for p, off in end.get(TOPIC, {}).items():
            try:
                meta = OffsetAndMetadata(off, "spark-checkpoint", -1)   # kafka-python >= 2.1
            except TypeError:
                meta = OffsetAndMetadata(off, "spark-checkpoint")       # kafka-python 2.0.x
            offsets[TopicPartition(TOPIC, int(p))] = meta
        consumer.commit(offsets)
        print(f"[offsets] commit group={group} {dict((k.partition, v.offset) for k, v in offsets.items())}")
    return commit


spark.streams.addListener(MetricsListener("part5_progress.jsonl", on_progress=make_offset_committer(a.group)))

# Chaque requete est enregistree avec sa fonction de demarrage : la boucle de supervision (fin du fichier)
# la relance depuis son checkpoint si elle s'arrete sur une erreur transitoire (DNS, reseau, S3...).
STARTERS = {}


def register(name, start_fn):
    STARTERS[name] = start_fn


# ---------------------------------------------------------------- source + nettoyage
raw = kafka_stream(spark, starting_offsets="earliest", max_offsets=20000)
orders = parse_orders(raw).filter(F.col("order_id").isNotNull() & F.col("event_time").isNotNull())

# 1. Dedoublonnage borne par le watermark : dropDuplicatesWithinWatermark (Spark 3.5) supprime les
#    doublons (order_id, status) arrivant a moins de 10 min d'intervalle ; l'etat est purge au-dela.
deduped = (orders.withWatermark("event_time", "10 minutes")
                 .dropDuplicatesWithinWatermark(["order_id", "status"]))

# 2. Enrichissement : jointure stream-static avec le referentiel restaurants (broadcast) + distance_band
restaurants = (spark.read.schema(RESTAURANT_SCHEMA).json(RESTAURANTS_PATH)
               .select("restaurant_id", F.col("name").alias("restaurant_name"), "category"))
enriched = (deduped.join(F.broadcast(restaurants), "restaurant_id", "left")
            .withColumn("distance_band", F.when(F.col("distance_km") < 2, "court")
                                          .when(F.col("distance_km") <= 5, "moyen")
                                          .otherwise("long"))
            .withColumn("date", F.to_date("event_time")))

# 3. Sink Silver : Parquet partitionne par city et date
register("p5_silver", lambda: enriched.writeStream.queryName("p5_silver").format("parquet")
 .option("path", f"{LAKE}/silver/orders_clean/")
 .option("checkpointLocation", f"{CK}/silver_orders_clean/")
 .partitionBy("city", "date").outputMode("append")
 .trigger(processingTime=a.trigger).start())

is_ = lambda s: F.col("status") == s  # noqa: E731

# 4a. Tumbling 10 min : nombre de commandes et CA par ville
tumbling = (enriched.groupBy(F.window("event_time", "10 minutes"), "city")
            .agg(F.sum(is_("CREATED").cast("int")).alias("orders_created"),
                 F.sum(is_("DELIVERED").cast("int")).alias("orders_delivered"),
                 F.round(F.sum(F.when(is_("DELIVERED"), F.col("amount_mad")).otherwise(0.0)), 2).alias("revenue_mad"),
                 F.count("*").alias("events"))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "city", "orders_created", "orders_delivered", "revenue_mad", "events"))

# 5. Sink Gold Delta (append : une fenetre est ecrite une seule fois, quand le watermark la depasse)
register("p5_gold_tumbling", lambda: tumbling.writeStream.queryName("p5_gold_tumbling").format("delta")
 .option("checkpointLocation", f"{CK}/gold_kpi_city_10min/")
 .outputMode("append").trigger(processingTime=a.trigger)
 .start(f"{LAKE}/gold/kpi_city_10min/"))

# 4b. Sliding 10 min glissant toutes les 5 min : taux d'annulation
sliding = (enriched.groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
           .agg(F.sum(is_("CREATED").cast("int")).alias("created"),
                F.sum(is_("CANCELLED").cast("int")).alias("cancelled"))
           .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"), "city",
                   "created", "cancelled",
                   F.round(F.when(F.col("created") > 0, F.col("cancelled") / F.col("created")), 4).alias("cancel_rate")))
register("p5_gold_sliding", lambda: sliding.writeStream.queryName("p5_gold_sliding").format("delta")
 .option("checkpointLocation", f"{CK}/gold_cancel_rate_sliding/")
 .outputMode("append").trigger(processingTime=a.trigger)
 .start(f"{LAKE}/gold/cancel_rate_sliding/"))

# 4c. Session window (5 min d'inactivite) par livreur : duree de la session de travail
sessions = (enriched.groupBy(F.session_window("event_time", "5 minutes"), "courier_id", "city")
            .agg(F.min("event_time").alias("first_event"), F.max("event_time").alias("last_event"),
                 F.count("*").alias("events"),
                 F.approx_count_distinct("order_id").alias("orders"))
            .select(F.col("session_window.start").alias("session_start"),
                    F.col("session_window.end").alias("session_end"), "courier_id", "city", "events", "orders",
                    F.round((F.unix_timestamp("last_event") - F.unix_timestamp("first_event")) / 60, 1)
                     .alias("work_minutes")))
register("p5_gold_sessions", lambda: sessions.writeStream.queryName("p5_gold_sessions").format("delta")
 .option("checkpointLocation", f"{CK}/gold_courier_sessions/")
 .outputMode("append").trigger(processingTime=a.trigger)
 .start(f"{LAKE}/gold/courier_sessions/"))

# Vue console pour la demonstration (update : fenetres en cours de calcul)
if a.console:
    register("p5_live_console", lambda: tumbling.orderBy("window_start", "city")
     .writeStream.queryName("p5_live_console").format("console")
     .outputMode("complete").option("numRows", 30).option("truncate", False)
     .trigger(processingTime=a.trigger).start())

queries = {name: start() for name, start in STARTERS.items()}
print("Requetes actives :", list(queries))

# ---------------------------------------------------------------- supervision
deadline = time.time() + a.duration if a.duration > 0 else float("inf")
try:
    while time.time() < deadline:
        time.sleep(5)
        for name, q in list(queries.items()):
            if not q.isActive and q.exception() is not None:
                print(f"[supervision] {name} arretee sur erreur : {str(q.exception()).splitlines()[0][:200]}")
                print(f"[supervision] redemarrage de {name} dans 15 s, a partir de son checkpoint")
                time.sleep(15)
                queries[name] = STARTERS[name]()
except KeyboardInterrupt:
    print("Arret demande (Ctrl+C)")
finally:
    for q in spark.streams.active:
        print("stop", q.name)
        q.stop()
spark.stop()
