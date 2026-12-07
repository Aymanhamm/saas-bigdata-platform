"""
Partie 4 - Structured Streaming depuis Kafka.

  spark-submit /workspace/jobs/part4_streaming.py --queries raw,bronze          (captures micro-batches + Bronze)
  spark-submit /workspace/jobs/part4_streaming.py --queries counts              (comptage complete)
  spark-submit /workspace/jobs/part4_streaming.py --queries watermark,late      (demonstration du watermark)

Le producteur doit tourner en parallele : producer.py --mode kafka --rate 20
"""
import argparse

from pyspark.sql import functions as F

from common import LAKE, get_spark
from streaming_common import MetricsListener, await_queries, kafka_stream, parse_orders, streaming_conf

ap = argparse.ArgumentParser()
ap.add_argument("--queries", default="raw,bronze,counts,watermark,late")
ap.add_argument("--trigger", default="10 seconds")
ap.add_argument("--duration", type=int, default=0, help="secondes (0 = jusqu'a Ctrl+C)")
a = ap.parse_args()
wanted = set(a.queries.split(","))

spark = get_spark("P4-structured-streaming", spark__cores__max="3", **streaming_conf("p4"))
spark.streams.addListener(MetricsListener("part4_progress.jsonl"))

# 1. Source Kafka : chaque message est une nouvelle ligne de la "table infinie"
raw = kafka_stream(spark, "latest")
# 2. value -> colonnes typees
orders = parse_orders(raw)

# 3. Flux brut en console (append : seules les nouvelles lignes de chaque micro-batch)
if "raw" in wanted:
    (orders.drop("kafka_ts")
     .writeStream.queryName("p4_raw_console").format("console")
     .outputMode("append").option("truncate", False).option("numRows", 15)
     .trigger(processingTime=a.trigger).start())

# 4. Bronze : JSON brut tel que lu dans Kafka (+ metadonnees), checkpoint dedie
if "bronze" in wanted:
    (raw.select(F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
                "topic", "partition", "offset", "timestamp")
     .writeStream.queryName("p4_bronze_json").format("json")
     .option("path", f"{LAKE}/bronze/orders_raw/")
     .option("checkpointLocation", f"{LAKE}/checkpoints/bronze_orders_raw/")
     .outputMode("append").trigger(processingTime="30 seconds").start())

# 5. Nombre de commandes par ville et par statut (complete : toute la table resultat a chaque batch)
if "counts" in wanted:
    (orders.groupBy("city", "status").count().orderBy("city", "status")
     .writeStream.queryName("p4_counts_complete").format("console")
     .outputMode("complete").option("numRows", 50).option("truncate", False)
     .trigger(processingTime=a.trigger).start())

# 6. Watermark de 10 minutes : agregation fenetree en mode update.
#    Un evenement dont event_time < (max(event_time) vu - 10 min) est ignore par l'agregation ;
#    le listener journalise numRowsDroppedByWatermark (results/part4_progress.jsonl).
if "watermark" in wanted:
    (orders.withWatermark("event_time", "10 minutes")
     .groupBy(F.window("event_time", "5 minutes"), "city").count()
     .select(F.col("window.start").alias("win_start"), F.col("window.end").alias("win_end"), "city", "count")
     .writeStream.queryName("p4_watermark_update").format("console")
     .outputMode("update").option("numRows", 40).option("truncate", False)
     .trigger(processingTime=a.trigger).start())

# Evenements arrives en retard (delai = heure d'arrivee Kafka - event_time) pour illustrer le watermark
if "late" in wanted:
    (orders.withColumn("retard_min", F.round((F.unix_timestamp("kafka_ts") - F.unix_timestamp("event_time")) / 60, 1))
     .filter(F.col("retard_min") > 1)
     .withColumn("au_dela_watermark_10min", F.col("retard_min") > 10)
     .select("order_id", "status", "city", "event_time", "kafka_ts", "retard_min", "au_dela_watermark_10min")
     .writeStream.queryName("p4_late_events").format("console")
     .outputMode("append").option("truncate", False)
     .trigger(processingTime=a.trigger).start())

print("Requetes actives :", [q.name for q in spark.streams.active])
await_queries(spark, a.duration)
spark.stop()
