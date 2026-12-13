"""Utilitaires partages par les jobs PySpark (session, schemas, mesures, sauvegarde des resultats)."""
import contextlib
import io
import json
import os
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField, StructType,
                               TimestampType)

LAKE = os.environ.get("LAKE", "s3a://lake")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "orders")
RESULTS = Path(os.environ.get("RESULTS_DIR", "/workspace/results"))
RESULTS.mkdir(parents=True, exist_ok=True)

HISTORY_PATH = f"{LAKE}/bronze/history/orders_history.jsonl"
RESTAURANTS_PATH = f"{LAKE}/bronze/ref/restaurants.json"

# Schema explicite (Partie 3) reutilise par from_json en streaming (Parties 4 et 5)
ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("restaurant_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("amount_mad", DoubleType(), True),
    StructField("items_count", IntegerType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("courier_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
])

RESTAURANT_SCHEMA = StructType([
    StructField("restaurant_id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("category", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])


def get_spark(app_name: str, **conf) -> SparkSession:
    b = SparkSession.builder.appName(app_name).config("spark.sql.session.timeZone", "UTC")
    for k, v in conf.items():
        b = b.config(k.replace("__", "."), v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark


@contextlib.contextmanager
def timed(label: str, store: dict):
    t0 = time.perf_counter()
    yield
    store[label] = round(time.perf_counter() - t0, 3)
    print(f"[temps] {label}: {store[label]} s")


def bench(label: str, fn, store: dict, runs: int = 3):
    """Execute fn() `runs` fois et garde le meilleur temps (elimine le cout de premier lancement)."""
    times, res = [], None
    for _ in range(runs):
        t0 = time.perf_counter()
        res = fn()
        times.append(time.perf_counter() - t0)
    store[label] = round(min(times), 3)
    print(f"[temps] {label}: meilleur {store[label]} s sur {runs} essais {[round(x, 2) for x in times]}")
    return res


def explain_string(df, mode: str = "extended") -> str:
    """Retourne la sortie de df.explain(mode) sous forme de texte."""
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode)
    return buf.getvalue()


def save_text(name: str, text: str):
    p = RESULTS / name
    p.write_text(text, encoding="utf-8")
    print(f"-> {p}")


def save_json(name: str, obj):
    save_text(name, json.dumps(obj, indent=2, ensure_ascii=False, default=str))


def load_json(name: str, default=None):
    p = RESULTS / name
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else default


def rows_to_markdown(headers, rows) -> str:
    def fmt(v):
        return f"{v:,.2f}".replace(",", " ") if isinstance(v, float) else str(v)
    lines = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    lines += ["| " + " | ".join(fmt(v) for v in r) + " |" for r in rows]
    return "\n".join(lines) + "\n"


def df_to_markdown(df, limit: int = 50) -> str:
    rows = df.limit(limit).collect()
    return rows_to_markdown(df.columns, [list(r) for r in rows])


def hold_ui(spark):
    """Garde l'application (et son UI sur :4040) ouverte pour les captures si HOLD_UI=1."""
    if os.environ.get("HOLD_UI") == "1":
        input("\nSpark UI disponible sur http://localhost:4040 - appuyez sur Entree pour terminer...")


def list_s3(spark, path: str, recursive: bool = False):
    """Liste un dossier du lac via l'API Hadoop FileSystem (cote driver)."""
    jvm = spark._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(hpath):
        return []
    if recursive:
        it = fs.listFiles(hpath, True)
        out = []
        while it.hasNext():
            out.append(it.next().getPath().toString())
        return out
    return [s.getPath().toString() for s in fs.listStatus(hpath)]


def read_s3_text(spark, path: str) -> str:
    jvm = spark._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
    stream = fs.open(hpath)
    reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream))
    lines = []
    line = reader.readLine()
    while line is not None:
        lines.append(line)
        line = reader.readLine()
    reader.close()
    return "\n".join(lines)
