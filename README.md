# Plateforme Big Data pour un SaaS multi-tenant

Projet Écosystème Big Data 2 (EMSI, 5e année, 2026–2027) : analyse quasi temps réel avec **Kafka**, **Spark 3.5**
(SparkCore, SQL/DataFrames, Structured Streaming), **Delta Lake**, **MinIO**, **GraphFrames** et **GraphX**, avec
restitution dans un tableau de bord **Next.js**.

Réalisé en binôme par **Ayman HAMMOUCH** et **Jalal ZRIOUAL**.

```
producer.py ──► Kafka (topic orders, 3 partitions) ──► Spark Structured Streaming ──► MinIO  lake/
                                                                                    bronze → silver → gold
graph/generate_graph_data.py ──► GraphFrames (PySpark) + GraphX (Scala) ──► lake/gold/graph_analysis/
lake/gold + silver ──► jobs/export_dashboard.py ──► dashboard Next.js (http://localhost:3000)
```

## Versions

| Composant | Version | Remarque |
|---|---|---|
| Apache Spark | 3.5.3 (Scala 2.12, Java 17, Python 3.10) | image `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu` |
| Apache Kafka | 3.8.1 (KRaft, sans ZooKeeper) | image `apache/kafka:3.8.1` |
| Connecteur Kafka | spark-sql-kafka-0-10_2.12:3.5.3, kafka-clients 3.4.1 | jars intégrés à l'image |
| Delta Lake | delta-spark_2.12:3.2.0 | compatible Spark 3.5 |
| GraphFrames | 0.8.4-spark3.5-s_2.12 | jar + module Python extrait du jar |
| hadoop-aws | 3.3.4 + aws-java-sdk-bundle 1.12.262 | accès S3A à MinIO |
| MinIO | `bitnamilegacy/minio:latest` (serveur + client `mc`) | `minio/minio` n'est plus publié sur Docker Hub ; console sur :9001 |
| Next.js | 14.2.35 (React 18) | Node.js 20 |

Toutes les dépendances Spark sont **pré-téléchargées dans l'image** (`docker/spark/Dockerfile`) : pas de
`--packages` au runtime, et le même interpréteur Python côté driver et côté executors.

## Arborescence

```
docker-compose.yml          Kafka, kafka-init, MinIO, mc, Spark master + 2 workers, history server, Jupyter, dashboard
docker/spark/               Dockerfile, spark-defaults.conf (S3A, Delta, event log), requirements
producer/                   producer.py (file|kafka), generate_restaurants.py
data/                       restaurants.json (200 lignes), orders_history.jsonl (généré), graph/*.csv
jobs/                       part1..part5 PySpark, streaming_common.py, common.py, export_dashboard.py
graph/                      generate_graph_data.py, graphframes_analysis.py, graphx_analysis.scala, compare_degrees.py
dashboard/                  application Next.js
results/                    sorties texte/markdown/png produites par les jobs
docs/Rapport_Projet_BigData_SaaS.pdf   rapport (10 pages) ; .docx = version Word
docs/Soutenance_Projet_BigData_SaaS.pptx  support de soutenance
docs/captures/              captures d'écran (Spark UI, terminal, dashboard) utilisées dans le rapport
docs/figures/               schéma d'architecture (make_architecture.py)
run.ps1                     raccourcis PowerShell pour chaque étape
```

## Prérequis (manuel, une fois)

1. **Docker Desktop** démarré. La plateforme utilise environ 4 à 6 Go de RAM pendant le streaming : fermer les
   applications lourdes avant les Parties 4 et 5 (sur un PC de 16 Go, Docker s'est bloqué quand il restait moins de
   1 Go libre).
2. **Au moins 30 Go libres** sur le disque qui héberge Docker (Settings → Resources → Advanced → *Disk image
   location* ; nous l'avons placé sur `D:\DockerData`).
3. Ports libres : 3000, 4040–4045, 7077, 8082, 8083, 8090, 8888, 9000, 9001, 9094, 18080. L'UI du Master écoute
   sur 8080 dans le conteneur mais est publiée sur **8090** (8080 est souvent pris par un service Windows).
4. (Optionnel) Node.js 20 pour lancer le dashboard hors Docker.

**Mémoire** (réglable dans `docker/spark/spark-defaults.conf`, monté dans les conteneurs, donc sans reconstruction) :
workers 2 × (2 cœurs, 1,5 Go), executors 768 Mo, driver 768 Mo, Kafka 512 Mo de heap. Le journal Kafka est sur le
volume `kafka-data` : le topic survit aux redémarrages, condition nécessaire au rejeu (exactly-once).

## Lancement pas à pas

Toutes les commandes se lancent depuis le dossier du projet, dans PowerShell.

### Partie 1 : cluster
```powershell
.\run.ps1 up          # 1er lancement : construction de l'image (~5-10 min)
.\run.ps1 status
.\run.ps1 part1
```
Vérifier : http://localhost:8090 (2 Workers ALIVE), http://localhost:9001 (bucket `lake`), `.\run.ps1 topic`
(3 partitions). Résultat dans `results/part1_cluster.txt`.

### Partie 2 : RDD
```powershell
.\run.ps1 history     # producer.py --mode file --n 50000 puis copie dans lake/bronze/history/
.\run.ps1 part2 -Hold # -Hold : l'UI http://localhost:4040 reste ouverte pour capturer le DAG
```
Les applications terminées restent consultables dans le History Server : http://localhost:18080.

### Partie 3 : Spark SQL
```powershell
.\run.ps1 part3 -Hold
```
Sorties : `results/part3_results.md`, `results/part3_explain_join.txt`, Parquet dans `lake/silver/orders_history/city=...`.

### Partie 4 : Structured Streaming (2 fenêtres PowerShell)
```powershell
.\run.ps1 producer                 # fenêtre 1 : 20 événements/s (laisser tourner)
.\run.ps1 part4 raw,bronze         # fenêtre 2 : captures micro-batches + fichiers Bronze (Ctrl+C pour arrêter)
.\run.ps1 part4 counts             # comptage ville x statut (complete)
.\run.ps1 part4 watermark,late     # watermark 10 min + événements en retard
```
Le producteur affiche `[LATE x min]` quand il publie un événement retardé (journal dans
`results/producer_late_events.log`) ; `results/part4_progress.jsonl` contient `rows_dropped_by_watermark`.

### Partie 5 : pipeline de production
```powershell
.\run.ps1 part5                     # fenêtre 2 (le producteur tourne toujours en fenêtre 1)
.\run.ps1 part5 --console           # variante pour la démo : ajoute l'affichage console des KPI (plus de calcul)
```
Le premier micro-batch rattrape tout ce qui est déjà dans Kafka (`startingOffsets=earliest`, 20 000 messages max par
batch) et prend 2 à 3 minutes ; ensuite chaque batch dure 10 à 40 s. Les premières lignes Gold n'apparaissent
qu'une fois une fenêtre de 10 min dépassée par le watermark (10 min), soit **environ 20 minutes** après le début
du flux. La progression (débit, durée des batches, watermark) est journalisée dans `results/part5_progress.jsonl`.

Preuve de reprise (fenêtre 3) :
```powershell
.\run.ps1 check avant_arret         # comptages + DESCRIBE HISTORY
.\run.ps1 offsets                   # contenu de checkpoints/silver_orders_clean/offsets
.\run.ps1 groups                    # kafka-consumer-groups.sh --describe --group orders-pipeline
```
Puis **Ctrl+C** dans la fenêtre 2, attendre 2 minutes (le producteur continue), relancer `.\run.ps1 part5`,
attendre 1 ou 2 micro-batches, et refaire `.\run.ps1 groups`, `.\run.ps1 offsets`, `.\run.ps1 check apres_redemarrage`.
`results/part5_recovery_counts.csv` doit montrer **0 doublon dans Silver** et des comptes Kafka/Silver cohérents.
Arrêter ensuite le producteur (Ctrl+C), laisser le pipeline rattraper, puis refaire un `check final`.

### Partie 6 : graphes
```powershell
.\run.ps1 graph       # génération, GraphFrames, GraphX (spark-shell Scala), comparaison des degrés
```
Sorties : `results/part6_graphframes.md`, `results/part6_graphx.md`, `results/part6_degree_comparison.md`,
`results/part6_subgraph_acme_u0007.png`, Parquet dans `lake/gold/graph_analysis/<table>/tenant_id=...`.

GraphX est lancé avec `spark-shell --master spark://spark-master:7077 --conf spark.ui.showConsoleProgress=false -i graph/graphx_analysis.scala` (Scala 2.12
du conteneur, GraphX est inclus dans Spark). GraphFrames est chargé grâce au jar placé dans `/opt/spark/jars`
(équivalent de `--packages graphframes:graphframes:0.8.4-spark3.5-s_2.12`).

### Dashboard
```powershell
.\run.ps1 export      # Gold/Silver -> dashboard/public/data/*.json
.\run.ps1 dashboard   # http://localhost:3000  (ou : docker compose --profile dashboard up -d --build)
```
Pour un rafraîchissement continu pendant le streaming :
`docker exec -it jupyter spark-submit /workspace/jobs/export_dashboard.py --every 60`.

### Preuves finales
```powershell
.\run.ps1 lake        # mc ls --recursive local/lake/  (Bronze, Silver, Gold)
```

## Arrêt / remise à zéro
```powershell
.\run.ps1 down        # arrête les conteneurs (les données MinIO sont conservées)
.\run.ps1 reset       # supprime aussi les volumes (lac MinIO, event logs)
```

## Interfaces

| URL | Service |
|---|---|
| http://localhost:8090 | Spark Master (workers, applications) |
| http://localhost:4040 | Spark UI de l'application en cours (DAG, stages, SQL, Structured Streaming) |
| http://localhost:18080 | Spark History Server (applications terminées) |
| http://localhost:9001 | Console MinIO (minioadmin / minioadmin) |
| http://localhost:8888 | JupyterLab (sans mot de passe, usage local uniquement) |
| http://localhost:3000 | Dashboard Next.js |

## Notes de conception

- **Dédoublonnage** : `dropDuplicatesWithinWatermark(["order_id","status"])` (Spark 3.5) = le `dropDuplicates`
  demandé, avec un état borné par le watermark de 10 minutes.
- **Offsets** : Spark ne commit pas ses offsets dans Kafka (la source de vérité est le checkpoint). Pour la comparaison
  avec `kafka-consumer-groups.sh`, un `StreamingQueryListener` recopie les offsets traités dans le groupe
  `orders-pipeline` après chaque micro-batch.
- **Gold** : la sortie Delta est en mode *append* : chaque fenêtre est écrite une seule fois, quand elle est fermée,
  dans une transaction Delta idempotente (`txnAppId`/`txnVersion` gérés par le sink), d'où l'exactly-once.
- **Producteur** : le `producer.py` de ce dépôt reproduit le comportement décrit dans l'énoncé (5 % de retards
  jusqu'à 15 min, 2 % de doublons). Si l'enseignant fournit le sien, il suffit de le déposer dans `producer/`.
