"""
Partie 5 - Preuves : relecture batch des tables Gold (Delta + DESCRIBE HISTORY), offsets du checkpoint,
et comptage Kafka vs Silver pour montrer la reprise sans perte ni doublon.

  spark-submit /workspace/jobs/part5_check.py --label avant_arret
  spark-submit /workspace/jobs/part5_check.py --label apres_redemarrage
"""
import argparse
import json
from datetime import datetime, timezone

from pyspark.sql import functions as F

from common import (KAFKA_BOOTSTRAP, LAKE, ORDER_SCHEMA, RESULTS, TOPIC, df_to_markdown, get_spark, list_s3,
                    read_s3_text, save_text)

ap = argparse.ArgumentParser()
ap.add_argument("--label", default="check")
a = ap.parse_args()
spark = get_spark(f"P5-check-{a.label}", spark__cores__max="1")
out = [f"# Partie 5 - verification ({a.label}) - {datetime.now(timezone.utc).isoformat(timespec='seconds')}\n"]

# ---------------------------------------------------------------- Gold Delta : lecture batch + historique
gold = f"{LAKE}/gold/kpi_city_10min/"
try:
    kpi = spark.read.format("delta").load(gold)
    out.append(f"## Gold kpi_city_10min ({kpi.count()} lignes) - 20 dernieres fenetres\n")
    out.append(df_to_markdown(kpi.orderBy(F.desc("window_start"), "city"), 20))
    hist = spark.sql(f"DESCRIBE HISTORY delta.`{gold}`").select(
        "version", "timestamp", "operation", F.col("operationParameters").cast("string").alias("parameters"),
        F.col("operationMetrics").getItem("numOutputRows").alias("numOutputRows"))
    hist.show(30, truncate=False)
    out.append("\n## DESCRIBE HISTORY\n" + df_to_markdown(hist.orderBy(F.desc("version")), 30))
except Exception as exc:  # table pas encore creee (premiere fenetre pas encore fermee)
    out.append(f"Table Gold indisponible pour l'instant : {exc}\n")

# ---------------------------------------------------------------- offsets dans le checkpoint
ck = f"{LAKE}/checkpoints/silver_orders_clean"
files = sorted((p for p in list_s3(spark, ck + "/offsets") if p.rsplit("/", 1)[-1].isdigit()),
               key=lambda p: int(p.rsplit("/", 1)[-1]))
if files:
    last = files[-1]
    content = read_s3_text(spark, last)
    print(f"Dernier fichier d'offsets : {last}\n{content}")
    out.append(f"\n## Checkpoint : {len(files)} batchs, dernier = `{last}`\n```\n{content}\n```\n")
    commits = [p for p in list_s3(spark, ck + "/commits") if p.rsplit("/", 1)[-1].isdigit()]
    out.append(f"Batchs commites (dossier commits/) : {len(commits)}\n")

# ---------------------------------------------------------------- Kafka vs Silver
k = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
     .option("subscribe", TOPIC).option("startingOffsets", "earliest").option("endingOffsets", "latest").load()
     .select("partition", "offset", F.col("timestamp").alias("kafka_ts"),
             F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"))
     .select("partition", "offset", "kafka_ts", "o.*")).cache()
kafka_msgs = k.count()
kafka_pairs = k.select("order_id", "status").distinct().count()
end_offsets = {r["partition"]: r["max_off"] + 1 for r in k.groupBy("partition").agg(F.max("offset").alias("max_off")).collect()}

silver = spark.read.parquet(f"{LAKE}/silver/orders_clean/")
silver_rows = silver.count()
silver_pairs = silver.select("order_id", "status").distinct().count()

# Messages Kafka deja couverts par le checkpoint mais absents du Silver (=> rejetes car trop en retard)
covered = json.loads(content.splitlines()[-1]).get(TOPIC, {}) if files else {}
cond = None
for p, off in covered.items():
    c = (F.col("partition") == int(p)) & (F.col("offset") < off)
    cond = c if cond is None else (cond | c)
k_cov = k.filter(cond) if cond is not None else k.limit(0)
missing = (k_cov.join(silver.select("order_id", "status"), ["order_id", "status"], "left_anti")
           .withColumn("retard_min", F.round((F.unix_timestamp("kafka_ts") - F.unix_timestamp("event_time")) / 60, 1)))
n_missing = missing.select("order_id", "status").distinct().count()

counts = f"""
## Comptages
| Mesure | Valeur |
|---|---|
| Messages Kafka (topic {TOPIC}) | {kafka_msgs} |
| Fin de topic (offset par partition) | {end_offsets} |
| Offsets couverts par le checkpoint | {covered} |
| Paires distinctes (order_id, status) dans Kafka | {kafka_pairs} |
| Doublons Kafka (envoyes volontairement par le producteur) | {kafka_msgs - kafka_pairs} |
| Lignes Silver | {silver_rows} |
| Paires distinctes Silver | {silver_pairs} |
| **Doublons dans Silver** (doit valoir 0) | **{silver_rows - silver_pairs}** |
| Paires couvertes par le checkpoint mais absentes du Silver | {n_missing} |
"""
print(counts)
out.append(counts)
if n_missing:
    out.append("\nAbsents du Silver (attendu : evenements arrives > 10 min apres le watermark) :\n")
    out.append(df_to_markdown(missing.select("order_id", "status", "event_time", "kafka_ts", "retard_min")
                              .orderBy(F.desc("retard_min")), 15))

text = "\n".join(out)
save_text(f"part5_check_{a.label}.md", text)
with (RESULTS / "part5_recovery_counts.csv").open("a", encoding="utf-8") as f:
    f.write(f"{datetime.now(timezone.utc).isoformat()},{a.label},{kafka_msgs},{kafka_pairs},{silver_rows},"
            f"{silver_pairs},{n_missing}\n")
spark.stop()
