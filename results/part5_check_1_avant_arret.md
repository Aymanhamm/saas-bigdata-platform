# Partie 5 - verification (1_avant_arret) - 2026-12-07T00:13:25+00:00

## Gold kpi_city_10min (6 lignes) - 20 dernieres fenetres

| window_start | window_end | city | orders_created | orders_delivered | revenue_mad | events |
|---|---|---|---|---|---|---|
| 2026-12-06 23:50:00 | 2026-12-07 00:00:00 | Agadir | 370 | 246 | 32 050.24 | 947 |
| 2026-12-06 23:50:00 | 2026-12-07 00:00:00 | Casablanca | 1016 | 735 | 90 729.05 | 2702 |
| 2026-12-06 23:50:00 | 2026-12-07 00:00:00 | Fes | 269 | 194 | 22 109.82 | 714 |
| 2026-12-06 23:50:00 | 2026-12-07 00:00:00 | Marrakech | 576 | 408 | 52 472.45 | 1512 |
| 2026-12-06 23:50:00 | 2026-12-07 00:00:00 | Rabat | 736 | 515 | 63 853.05 | 1947 |
| 2026-12-06 23:50:00 | 2026-12-07 00:00:00 | Tanger | 458 | 311 | 37 931.25 | 1180 |


## DESCRIBE HISTORY
| version | timestamp | operation | parameters | numOutputRows |
|---|---|---|---|---|
| 8 | 2026-12-07 00:20:52 | STREAMING UPDATE | {outputMode -> Append, queryId -> 5e830029-fbd5-485e-9697-44a725f3a00c, epochId -> 8} | 0 |
| 7 | 2026-12-07 00:19:36 | STREAMING UPDATE | {outputMode -> Append, queryId -> 5e830029-fbd5-485e-9697-44a725f3a00c, epochId -> 7} | 0 |
| 6 | 2026-12-07 00:18:26 | STREAMING UPDATE | {outputMode -> Append, queryId -> 5e830029-fbd5-485e-9697-44a725f3a00c, epochId -> 6} | 0 |
| 5 | 2026-12-07 00:17:15 | STREAMING UPDATE | {outputMode -> Append, queryId -> 5e830029-fbd5-485e-9697-44a725f3a00c, epochId -> 5} | 0 |
| 4 | 2026-12-07 00:16:04 | STREAMING UPDATE | {outputMode -> Append, queryId -> 5e830029-fbd5-485e-9697-44a725f3a00c, epochId -> 4} | 0 |
| 3 | 2026-12-07 00:14:33 | STREAMING UPDATE | {outputMode -> Append, queryId -> 5e830029-fbd5-485e-9697-44a725f3a00c, epochId -> 3} | 0 |
| 2 | 2026-12-07 00:13:15 | STREAMING UPDATE | {outputMode -> Append, queryId -> 5e830029-fbd5-485e-9697-44a725f3a00c, epochId -> 2} | 6 |
| 1 | 2026-12-07 00:11:43 | STREAMING UPDATE | {outputMode -> Append, queryId -> 5e830029-fbd5-485e-9697-44a725f3a00c, epochId -> 1} | 0 |
| 0 | 2026-12-07 00:10:05 | STREAMING UPDATE | {outputMode -> Append, queryId -> 5e830029-fbd5-485e-9697-44a725f3a00c, epochId -> 0} | 0 |


## Checkpoint : 23 batchs, dernier = `s3a://lake/checkpoints/silver_orders_clean/offsets/22`
```
v1
{"batchWatermarkMs":1796602244000,"batchTimestampMs":1796602871346,"conf":{"spark.sql.streaming.stateStore.providerClass":"org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider","spark.sql.streaming.join.stateFormatVersion":"2","spark.sql.streaming.stateStore.compression.codec":"lz4","spark.sql.streaming.stateStore.rocksdb.formatVersion":"5","spark.sql.streaming.statefulOperator.useStrictDistribution":"true","spark.sql.streaming.flatMapGroupsWithState.stateFormatVersion":"2","spark.sql.streaming.multipleWatermarkPolicy":"min","spark.sql.streaming.aggregation.stateFormatVersion":"2","spark.sql.shuffle.partitions":"4"}}
{"orders":{"2":10811,"1":10765,"0":10681}}
```

Batchs commites (dossier commits/) : 22


## Comptages
| Mesure | Valeur |
|---|---|
| Messages Kafka (topic orders) | 32787 |
| Fin de topic (offset par partition) | {0: 10780, 1: 10954, 2: 11053} |
| Offsets couverts par le checkpoint | {'2': 10811, '1': 10765, '0': 10681} |
| Paires distinctes (order_id, status) dans Kafka | 32182 |
| Doublons Kafka (envoyes volontairement par le producteur) | 605 |
| Lignes Silver | 31810 |
| Paires distinctes Silver | 31810 |
| **Doublons dans Silver** (doit valoir 0) | **0** |
| Paires couvertes par le checkpoint mais absentes du Silver | 187 |


Absents du Silver (attendu : evenements arrives > 10 min apres le watermark) :

| order_id | status | event_time | kafka_ts | retard_min |
|---|---|---|---|---|
| ORD-601115384 | CREATED | 2026-12-06 23:57:24 | 2026-12-07 00:12:21.674000 | 15.00 |
| ORD-601118360 | CREATED | 2026-12-07 00:04:50 | 2026-12-07 00:19:48.428000 | 15.00 |
| ORD-601116843 | PICKED_UP | 2026-12-07 00:01:42 | 2026-12-07 00:16:41.024000 | 15.00 |
| ORD-601115789 | PICKED_UP | 2026-12-06 23:59:45 | 2026-12-07 00:14:44.106000 | 15.00 |
| ORD-601115458 | CREATED | 2026-12-06 23:57:36 | 2026-12-07 00:12:30.149000 | 14.90 |
| ORD-601114540 | PICKED_UP | 2026-12-06 23:56:00 | 2026-12-07 00:10:52.026000 | 14.90 |
| ORD-601115301 | DELIVERED | 2026-12-06 23:59:08 | 2026-12-07 00:14:03.549000 | 14.90 |
| ORD-601116300 | DELIVERED | 2026-12-07 00:00:31 | 2026-12-07 00:15:27.451000 | 14.90 |
| ORD-601116045 | DELIVERED | 2026-12-07 00:00:42 | 2026-12-07 00:15:34.961000 | 14.90 |
| ORD-601113896 | DELIVERED | 2026-12-06 23:54:48 | 2026-12-07 00:09:37.625000 | 14.80 |
| ORD-601114369 | CANCELLED | 2026-12-06 23:56:10 | 2026-12-07 00:10:55.452000 | 14.80 |
| ORD-601115673 | DELIVERED | 2026-12-06 23:59:31 | 2026-12-07 00:14:20.208000 | 14.80 |
| ORD-601116065 | DELIVERED | 2026-12-07 00:01:14 | 2026-12-07 00:16:04.564000 | 14.80 |
| ORD-601117357 | DELIVERED | 2026-12-07 00:04:06 | 2026-12-07 00:18:56.830000 | 14.80 |
| ORD-601114151 | PICKED_UP | 2026-12-06 23:55:21 | 2026-12-07 00:10:00.511000 | 14.70 |
