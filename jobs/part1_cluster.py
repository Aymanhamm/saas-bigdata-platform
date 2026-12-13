"""Partie 1 - Verification du cluster Spark standalone et du lac MinIO."""
import time

from common import LAKE, get_spark, hold_ui, list_s3, save_text

spark = get_spark("P1-cluster-check")
sc = spark.sparkContext

# Attendre que les executors des 2 workers soient enregistres (sinon defaultParallelism est sous-estime)
for _ in range(30):
    execs = [e for e in sc._jsc.sc().statusTracker().getExecutorInfos()]
    if len(execs) - 1 >= 4:   # -1 : le driver figure dans la liste
        break
    time.sleep(1)

execs = sc._jsc.sc().statusTracker().getExecutorInfos()
executors = sorted(f"{e.host()}:{e.port()}" for e in execs)

# Un petit job distribue pour voir les taches reparties sur les executors
import socket  # noqa: E402

hosts = (sc.parallelize(range(1_000_000), sc.defaultParallelism)
         .mapPartitions(lambda it: [(socket.gethostname(), sum(1 for _ in it))])
         .reduceByKey(lambda a, b: a + b)
         .collect())

report = f"""Spark version       : {spark.version}
Master              : {sc.master}
appName             : {sc.appName}
applicationId       : {sc.applicationId}
defaultParallelism  : {sc.defaultParallelism}
Driver + executors  : {executors}
Repartition du job  : {sorted(hosts)}
Contenu de {LAKE}/   : {list_s3(spark, LAKE + '/')}
"""
print(report)
save_text("part1_cluster.txt", report)
hold_ui(spark)
spark.stop()
