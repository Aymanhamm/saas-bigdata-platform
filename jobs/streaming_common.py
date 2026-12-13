"""Lecture Kafka + parsing, et listener de metriques communs aux Parties 4 et 5."""
import json
import time

from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from common import KAFKA_BOOTSTRAP, LAKE, ORDER_SCHEMA, RESULTS, TOPIC


def streaming_conf(app_tag: str) -> dict:
    """Configuration commune aux jobs de streaming.

    - checkpoint par defaut sur MinIO pour les requetes sans checkpointLocation explicite (sinks console) :
      sans cela Spark utilise /tmp local, et l'etat ecrit sur un worker est introuvable depuis l'autre ;
    - 4 partitions d'etat : chaque partition ecrit de petits fichiers sur S3 a chaque micro-batch.
    """
    return {
        "spark__sql__streaming__checkpointLocation": f"{LAKE}/checkpoints/console/{app_tag}-{int(time.time())}",
        "spark__sql__shuffle__partitions": "4",
    }


def kafka_stream(spark, starting_offsets="latest", max_offsets=None):
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
              .option("subscribe", TOPIC)
              .option("startingOffsets", starting_offsets)
              .option("failOnDataLoss", "false"))
    if max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", max_offsets)
    return reader.load()


def parse_orders(raw):
    """value (bytes) -> colonnes typees avec from_json + metadonnees Kafka."""
    return (raw.select(F.col("value").cast("string").alias("json"),
                       F.col("partition").alias("kafka_partition"),
                       F.col("offset").alias("kafka_offset"),
                       F.col("timestamp").alias("kafka_ts"))
               .withColumn("o", F.from_json("json", ORDER_SCHEMA))
               .select("o.*", "kafka_partition", "kafka_offset", "kafka_ts"))


class MetricsListener(StreamingQueryListener):
    """Journalise debit, duree de batch et lignes rejetees par le watermark dans results/<fichier>."""

    def __init__(self, filename, on_progress=None):
        super().__init__()
        self.path = RESULTS / filename
        self.on_progress = on_progress

    def onQueryStarted(self, event):
        print(f"[listener] demarrage {event.name} id={event.id}")

    def onQueryProgress(self, event):
        p = json.loads(event.progress.json)
        dropped = sum(op.get("numRowsDroppedByWatermark", 0) for op in p.get("stateOperators", []))
        state_rows = sum(op.get("numRowsTotal", 0) for op in p.get("stateOperators", []))
        rec = {
            "ts": p.get("timestamp"), "query": p.get("name"), "batch": p.get("batchId"),
            "input_rows": p.get("numInputRows"),
            "input_rows_per_s": round(p.get("inputRowsPerSecond") or 0, 2),
            "processed_rows_per_s": round(p.get("processedRowsPerSecond") or 0, 2),
            "batch_ms": p.get("durationMs", {}).get("triggerExecution"),
            "watermark": p.get("eventTime", {}).get("watermark"),
            "max_event_time": p.get("eventTime", {}).get("max"),
            "rows_dropped_by_watermark": dropped,
            "state_rows": state_rows,
            "end_offsets": p.get("sources", [{}])[0].get("endOffset"),
        }
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec) + "\n")
        if dropped:
            print(f"[listener] {rec['query']} batch {rec['batch']}: {dropped} ligne(s) rejetee(s) par le "
                  f"watermark (watermark={rec['watermark']})")
        if self.on_progress:
            try:
                self.on_progress(p)
            except Exception as exc:  # ne jamais tuer la requete a cause du listener
                print("[listener] erreur callback:", exc)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[listener] arret {event.id} exception={event.exception}")


def await_queries(spark, duration_s: int):
    """Attend la fin (Ctrl+C ou duree ecoulee) puis arrete proprement toutes les requetes."""
    try:
        if duration_s > 0:
            deadline = time.time() + duration_s
            while time.time() < deadline and spark.streams.active:
                time.sleep(2)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nArret demande (Ctrl+C)")
    finally:
        for q in spark.streams.active:
            print("stop", q.name)
            q.stop()
