"""
Exporte les tables Gold/Silver (Parquet + Delta) en petits JSON lus par le dashboard Next.js.

  spark-submit /workspace/jobs/export_dashboard.py            (une fois)
  spark-submit /workspace/jobs/export_dashboard.py --every 60 (boucle : rafraichit toutes les 60 s)
"""
import argparse
import json
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import LAKE, RESULTS, get_spark

OUT = Path("/workspace/dashboard/public/data")
OUT.mkdir(parents=True, exist_ok=True)
ap = argparse.ArgumentParser()
ap.add_argument("--every", type=int, default=0)
a = ap.parse_args()
spark = get_spark("dashboard-export", spark__cores__max="1")


def rows(df, limit=500):
    return [{k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in r.asDict().items()}
            for r in df.limit(limit).collect()]


def dump(name, obj):
    (OUT / f"{name}.json").write_text(json.dumps(obj, ensure_ascii=False, default=str), encoding="utf-8")


def safe(name, fn):
    try:
        dump(name, fn())
        print("ok", name)
    except Exception as exc:
        print(f"skip {name}: {str(exc).splitlines()[0][:160]}")


def export_once():
    safe("batch_city", lambda: rows(
        spark.read.parquet(f"{LAKE}/silver/orders_history/").filter("status = 'DELIVERED'")
        .groupBy("city").agg(F.round(F.sum("amount_mad"), 2).alias("revenue_mad"), F.count("*").alias("delivered"),
                             F.round(F.avg("amount_mad"), 2).alias("avg_basket"))
        .orderBy(F.desc("revenue_mad"))))
    safe("batch_category", lambda: rows(
        spark.read.parquet(f"{LAKE}/silver/orders_history/").filter("status = 'DELIVERED'")
        .join(spark.read.json(f"{LAKE}/bronze/ref/restaurants.json").select("restaurant_id", "category"), "restaurant_id")
        .groupBy("category").agg(F.round(F.sum("amount_mad"), 2).alias("revenue_mad")).orderBy(F.desc("revenue_mad"))))
    safe("kpi_city_10min", lambda: rows(
        spark.read.format("delta").load(f"{LAKE}/gold/kpi_city_10min/").orderBy(F.desc("window_start"), "city"), 300))
    safe("cancel_rate", lambda: rows(
        spark.read.format("delta").load(f"{LAKE}/gold/cancel_rate_sliding/").orderBy(F.desc("window_start"), "city"), 300))
    safe("courier_sessions", lambda: rows(
        spark.read.format("delta").load(f"{LAKE}/gold/courier_sessions/").orderBy(F.desc("session_start")), 200))
    safe("graph_tenants", lambda: rows(spark.read.parquet(f"{LAKE}/gold/graph_analysis/tenant_stats").orderBy("tenant_id")))
    safe("graph_anomalies", lambda: rows(
        spark.read.parquet(f"{LAKE}/gold/graph_analysis/anomalies").orderBy("tenant_id", "rule", "entity_id")))
    safe("graph_top_pagerank", lambda: rows(
        spark.read.parquet(f"{LAKE}/gold/graph_analysis/graphx_metrics")
        .withColumn("rk", F.row_number().over(Window.partitionBy("tenant_id").orderBy(F.desc("pagerank"))))
        .filter("rk <= 8").drop("rk").orderBy("tenant_id", F.desc("pagerank"))))
    sub = RESULTS / "part6_subgraph.json"
    if sub.exists():
        shutil.copy(sub, OUT / "subgraph.json")
    progress = RESULTS / "part5_progress.jsonl"
    if progress.exists():
        lines = [json.loads(x) for x in progress.read_text(encoding="utf-8").splitlines()[-400:] if x.strip()]
        dump("stream_metrics", [x for x in lines if x.get("query") == "p5_silver"][-60:])
    dump("meta", {"exported_at": datetime.now(timezone.utc).isoformat(timespec="seconds")})


while True:
    export_once()
    if a.every <= 0:
        break
    time.sleep(a.every)
spark.stop()
