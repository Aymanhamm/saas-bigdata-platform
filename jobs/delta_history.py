"""Partie 5 - DESCRIBE HISTORY sur les tables Delta de la couche Gold.

Chaque micro-batch du pipeline est une transaction Delta (operation STREAMING UPDATE) identifiee par
(queryId, epochId) : c'est ce qui rend l'ecriture idempotente en cas de rejeu.
Usage : .\\run.ps1 delta  [nom_table]  (defaut : kpi_city_10min)
"""
import sys
from common import LAKE, get_spark

table = sys.argv[1] if len(sys.argv) > 1 else "kpi_city_10min"
spark = get_spark("P5-delta-history", spark__cores__max="1")
spark.sparkContext.setLogLevel("ERROR")
path = f"{LAKE}/gold/{table}"
print(f"DESCRIBE HISTORY delta.`{path}`")
(spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
      .selectExpr("version", "timestamp", "operation",
                  "operationParameters['outputMode'] AS outputMode",
                  "operationParameters['epochId'] AS epochId",
                  "operationMetrics['numOutputRows'] AS numOutputRows",
                  "operationMetrics['numAddedFiles'] AS addedFiles")
      .show(25, truncate=False))
print("Lignes actuelles dans la table :", spark.read.format("delta").load(path).count())
spark.stop()
