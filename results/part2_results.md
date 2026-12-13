# Partie 2 - Resultats RDD

Lignes lues : 50998 - apres dedoublonnage (order_id, status) : 50000 (998 doublons retires)

## CA et panier moyen par ville (DELIVERED)
| Ville | CA (MAD) | Commandes livrees | Panier moyen (MAD) |
|---|---|---|---|
| Casablanca | 521 889.82 | 4296 | 121.48 |
| Rabat | 399 610.11 | 3287 | 121.57 |
| Marrakech | 324 463.30 | 2631 | 123.32 |
| Tanger | 253 272.61 | 2077 | 121.94 |
| Agadir | 207 142.37 | 1704 | 121.56 |
| Fes | 144 161.08 | 1168 | 123.43 |

## Top 5 restaurants
| Rang | restaurant_id | Nom | Commandes livrees |
|---|---|---|---|
| 1 | R-144 | Riad Bistro Italien (Rabat) | 98 |
| 2 | R-166 | Dar Grill Patisserie (Marrakech) | 95 |
| 3 | R-163 | Medina Express Italien (Fes) | 95 |
| 4 | R-054 | Le Delice Tacos (Marrakech) | 95 |
| 5 | R-132 | Corniche Gourmand Asiatique (Marrakech) | 94 |

## Transformations / actions
Transformations (lazy) : textFile, map, reduceByKey, values, filter, cache, aggregateByKey, mapValues
Actions (declenchent un job) : count, collect, takeOrdered

## Lineage
```
(2) PythonRDD[21] at collect at /workspace/jobs/part2_rdd.py:44 []
 |  MapPartitionsRDD[14] at mapPartitions at PythonRDD.scala:160 []
 |  ShuffledRDD[13] at partitionBy at NativeMethodAccessorImpl.java:0 []
 +-(2) PairwiseRDD[12] at aggregateByKey at /workspace/jobs/part2_rdd.py:33 []
    |  PythonRDD[11] at aggregateByKey at /workspace/jobs/part2_rdd.py:33 []
    |  PythonRDD[6] at RDD at PythonRDD.scala:53 []
    |      CachedPartitions: 2; MemorySize: 821.6 KiB; DiskSize: 0.0 B
    |  MapPartitionsRDD[5] at mapPartitions at PythonRDD.scala:160 []
    |  ShuffledRDD[4] at partitionBy at NativeMethodAccessorImpl.java:0 []
    +-(2) PairwiseRDD[3] at reduceByKey at /workspace/jobs/part2_rdd.py:22 []
       |  PythonRDD[2] at reduceByKey at /workspace/jobs/part2_rdd.py:22 []
       |  s3a://lake/bronze/history/orders_history.jsonl MapPartitionsRDD[1] at textFile at NativeMethodAccessorImpl.java:0 []
       |  s3a://lake/bronze/history/orders_history.jsonl HadoopRDD[0] at textFile at NativeMethodAccessorImpl.java:0 []
```
## Temps
{'ca_par_ville_seul': 0.941, 'total_rdd': 90.219}
