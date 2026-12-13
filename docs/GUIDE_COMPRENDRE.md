# Guide pour comprendre le projet (et préparer la soutenance)

Ce document explique **chaque technologie, chaque concept et chaque fichier** du projet, dans l'ordre où on les
rencontre. À lire avant la soutenance : les questions individuelles portent sur ces notions.

---

## 0. Le problème à résoudre

Une application SaaS (Next.js + PostgreSQL) sert plusieurs entreprises clientes (**tenants**). Elle produit beaucoup
d'événements. Si on calculait les statistiques directement dans PostgreSQL, on ralentirait l'application. On
construit donc une **chaîne analytique à côté** :

1. les événements sont envoyés dans **Kafka** (un tuyau de messages durable) ;
2. **Spark** les lit en continu, les nettoie et calcule des indicateurs ;
3. les résultats sont stockés dans un **lac de données** (MinIO) en couches Bronze / Silver / Gold ;
4. un **tableau de bord Next.js** affiche les indicateurs ;
5. une **analyse de graphes** vérifie qui a accès à quoi, tenant par tenant.

Les données de l'énoncé sont des commandes de livraison de repas (`orders`) ; la partie graphe porte sur les
utilisateurs, les rôles et les ressources du SaaS.

---

## 1. Les technologies, une par une

### Docker et Docker Compose
- **Docker** fait tourner chaque logiciel dans un *conteneur* isolé, avec toutes ses dépendances.
- **Docker Compose** (`docker-compose.yml`) décrit plusieurs conteneurs et leur réseau commun (`bigdata`) ; une
  commande (`docker compose up`) démarre toute la plateforme.
- Nos conteneurs : `kafka`, `kafka-init` (crée le topic puis s'arrête), `minio`, `mc` (client MinIO),
  `spark-master`, `spark-worker-1`, `spark-worker-2`, `spark-history`, `jupyter`, `dashboard` (optionnel).
- Dans le réseau Docker, les conteneurs s'appellent par leur nom : `kafka:9092`, `minio:9000`, `spark-master:7077`.

### Apache Kafka
- Système de **messagerie distribué** : des *producteurs* écrivent des messages dans un **topic**, des
  *consommateurs* les lisent.
- **Topic `orders`, 3 partitions** : le topic est découpé en 3 journaux. On peut ainsi lire en parallèle avec
  jusqu'à 3 tâches. Un message va dans une partition selon sa **clé** (ici `order_id`), donc tous les événements
  d'une même commande arrivent dans la même partition, dans l'ordre.
- **Offset** : numéro de position d'un message dans une partition (0, 1, 2…). Relire à partir d'un offset donné
  permet de **rejouer** les messages, et c'est la base de la tolérance aux pannes.
- **Consumer group** : un ensemble de consommateurs qui se partagent les partitions et enregistrent leurs offsets
  dans Kafka. La commande `kafka-consumer-groups.sh --describe` affiche CURRENT-OFFSET (lu), LOG-END-OFFSET
  (dernier écrit) et LAG (retard = différence des deux).
- **KRaft** : Kafka gère lui-même ses métadonnées (plus besoin de ZooKeeper). Un seul nœud joue *broker* et
  *controller*.
- Deux *listeners* : `kafka:9092` pour les conteneurs, `localhost:9094` pour Windows.

### MinIO et S3A
- **MinIO** est un stockage objet compatible **Amazon S3**. Il remplace HDFS dans notre projet. Bucket `lake`.
- Spark y accède avec le connecteur **S3A** (`hadoop-aws`), avec des chemins `s3a://lake/...`. La configuration
  (endpoint, clés, *path style*) est dans `docker/spark/spark-defaults.conf`.
- **Architecture médaillon** :
  - **Bronze** : données brutes, telles que reçues (JSON de Kafka, historique). On ne perd rien.
  - **Silver** : données nettoyées (sans doublons), typées, enrichies (catégorie du restaurant, `distance_band`),
    au format **Parquet**.
  - **Gold** : indicateurs agrégés prêts à afficher (KPI par fenêtre, analyse de graphe), au format **Delta Lake**.

### Formats de fichiers
- **JSON** : texte lisible, lent à lire, pas de schéma.
- **Parquet** : format **colonnaire** compressé avec schéma. On ne lit que les colonnes utiles (*column pruning*) et
  on saute des blocs grâce aux statistiques (*predicate pushdown*). Le **partitionnement** `city=Rabat/date=...`
  crée un dossier par valeur : un filtre sur la ville ne lit que son dossier.
- **Delta Lake** : Parquet + un **journal de transactions** (`_delta_log/`). Il apporte les transactions ACID,
  l'historique (`DESCRIBE HISTORY`), le *time travel* et des écritures idempotentes, utiles pour l'exactly-once.

### Apache Spark
Moteur de calcul distribué **en mémoire**.

| Élément | Dans notre projet |
|---|---|
| **Driver** | processus `spark-submit` dans le conteneur `jupyter` : il planifie le travail |
| **Cluster Manager** | Spark **Master** standalone (`spark://spark-master:7077`, UI :8080) |
| **Worker** | `spark-worker-1` et `-2` : 2 cœurs et 2 Go chacun |
| **Executor** | JVM lancée sur un worker (1 cœur, 1 Go) qui exécute les **tâches** |
| **SparkContext / SparkSession** | point d'entrée de l'application, connexion au Master |

Vocabulaire du calcul :
- **Transformation** (`map`, `filter`, `groupBy`…) : *lazy*, elle n'exécute rien et ajoute une étape au plan.
- **Action** (`count`, `collect`, `show`, `write`…) : déclenche l'exécution d'un **job**.
- **Job → stages → tasks** : un job est coupé en **stages** à chaque **shuffle** ; chaque stage a une tâche par
  partition.
- **Shuffle** : redistribution des données entre executors par clé (pour `reduceByKey`, `groupBy`, `join`). Il est
  coûteux (disque + réseau).
- **DAG** : graphe des étapes, visible dans la Spark UI (:4040, ou :18080 après la fin du job).
- **Lineage** : la « recette » d'un RDD. Si une partition est perdue, Spark la recalcule (tolérance aux pannes).

Les 4 API utilisées :
1. **SparkCore / RDD** (Partie 2) : bas niveau, fonctions Python arbitraires, aucune optimisation automatique.
2. **Spark SQL / DataFrame** (Partie 3) : tables avec schéma. L'optimiseur **Catalyst** réécrit le plan (filtres
   poussés, colonnes élaguées, choix de la jointure) ; le moteur **Tungsten** génère du code JVM compact.
3. **Structured Streaming** (Parties 4–5) : même API que les DataFrames, appliquée à un flux infini.
4. **GraphX / GraphFrames** (Partie 6) : graphes.

### GraphX et GraphFrames
- **GraphX** : bibliothèque de graphes de Spark, en **Scala**, basée sur les RDD. Les sommets ont un `VertexId`
  de type `Long`. Elle fournit des algorithmes : `degrees`, `connectedComponents`, `pageRank`, Pregel.
- **GraphFrames** : bibliothèque externe basée sur les **DataFrames**, utilisable en **Python**. Les sommets ont une
  colonne `id`, les arêtes `src` et `dst`. Elle permet la recherche de **motifs** (`find`) en syntaxe déclarative.

### Next.js
Framework React. Notre dashboard (`dashboard/`) lit des fichiers JSON exportés par Spark
(`jobs/export_dashboard.py`) et les affiche (barres SVG, tableaux, sous-graphe). Page `/` pour les commandes, page
`/graph?tenant=acme` pour les graphes, filtrée par tenant.

---

## 2. Les concepts de streaming à maîtriser

| Concept | Explication simple | Où dans le code |
|---|---|---|
| **Table infinie** | chaque message Kafka est une nouvelle ligne d'une table qui grandit sans fin ; on écrit une requête comme en batch et Spark la calcule par incréments | `part4_streaming.py` |
| **Micro-batch** | toutes les N secondes (`trigger(processingTime=...)`), Spark traite les nouveaux messages dans un petit job | tous les `.trigger(...)` |
| **Traitement continu** | `trigger(continuous=...)` : latence d'environ 1 ms, mais sans agrégations et en at-least-once (expérimental) | expliqué dans le rapport |
| **Modes de sortie** | `append` : nouvelles lignes définitives ; `update` : lignes modifiées ; `complete` : toute la table à chaque fois | `outputMode(...)` |
| **event_time vs heure d'arrivée** | `event_time` = moment réel de l'événement ; `kafka_ts` = moment de réception. Un livreur hors réseau envoie en retard | colonne `retard_min` |
| **Watermark** | « j'accepte les retards jusqu'à 10 min » : watermark = max(event_time vu) − 10 min. Plus vieux → ignoré par les agrégations, et l'état ancien est libéré | `withWatermark("event_time","10 minutes")` |
| **Fenêtre tumbling** | tranches fixes sans chevauchement : 12:00–12:10, 12:10–12:20… | `window(event_time, "10 minutes")` |
| **Fenêtre sliding** | fenêtres de 10 min qui démarrent toutes les 5 min, donc qui se chevauchent | `window(..., "10 minutes", "5 minutes")` |
| **Fenêtre session** | groupe les événements d'un livreur tant qu'il n'y a pas 5 min d'inactivité | `session_window(..., "5 minutes")` |
| **État (state)** | mémoire gardée entre les micro-batches (comptes en cours, clés déjà vues) | stocké dans `checkpoints/.../state` |
| **Checkpoint** | dossier où Spark note les offsets prévus (`offsets/`), les batches terminés (`commits/`) et l'état | `checkpointLocation` |
| **Dédoublonnage** | supprimer un 2e message identique (`order_id`, `status`) ; le watermark limite la mémoire nécessaire | `dropDuplicatesWithinWatermark` |
| **Jointure stream-static** | joindre chaque micro-batch avec une table fixe (restaurants), diffusée (*broadcast*) | `part5_pipeline.py` |
| **Exactly-once** | chaque message compte une seule fois dans le résultat, même après une panne | voir ci-dessous |

**Comment on obtient l'exactly-once** (question presque certaine à la soutenance) :
1. **Source rejouable** : Kafka garde les messages, on peut relire les offsets d'un batch.
2. **Checkpoint** : avant le batch N, Spark écrit `offsets/N` (de quel offset à quel offset). Après l'écriture du
   résultat, il écrit `commits/N`. Au redémarrage : si N n'est pas commité, il **rejoue exactement le même
   intervalle**.
3. **Sink idempotent ou transactionnel** : le sink fichier note les fichiers de chaque batch dans
   `_spark_metadata` ; Delta enregistre chaque batch comme une transaction unique. Un batch rejoué n'est donc pas
   écrit deux fois.
4. Le **sink console** n'a rien de tout cela : il imprime, et un batch rejoué est réimprimé (at-least-once).

---

## 3. Le projet fichier par fichier

| Fichier | Rôle |
|---|---|
| `docker-compose.yml` | toute l'infrastructure |
| `docker/spark/Dockerfile` | image Spark 3.5.3 + jars Kafka, S3A, Delta, GraphFrames + Jupyter, la même pour tous les nœuds (mêmes versions Python et Java partout, sinon erreurs) |
| `docker/spark/spark-defaults.conf` | configuration commune : master, MinIO, Delta, journaux d'événements |
| `producer/generate_restaurants.py` | crée `data/restaurants.json` (200 restaurants, 6 villes) |
| `producer/producer.py` | génère les commandes : `--mode file` (historique pour le batch) ou `--mode kafka` (temps réel), avec 5 % de retards et 2 % de doublons |
| `jobs/common.py` | session Spark, **schémas explicites**, outils de mesure |
| `jobs/part1_cluster.py` | affiche version, master, appName, defaultParallelism, executors |
| `jobs/part2_rdd.py` | CA et panier moyen par ville, top 5, lineage, en RDD |
| `jobs/part3_sql.py` | même chose en DataFrame et SQL, jointure, UDF vs when, Parquet, explain |
| `jobs/streaming_common.py` | lecture Kafka, `from_json`, listener de métriques |
| `jobs/part4_streaming.py` | console, Bronze, comptage complete, watermark |
| `jobs/part5_pipeline.py` | Silver, fenêtres, Gold Delta, commit des offsets dans le consumer group |
| `jobs/part5_check.py` | preuves : DESCRIBE HISTORY, offsets du checkpoint, comptages Kafka/Silver |
| `graph/generate_graph_data.py` | crée le graphe de 4 tenants + anomalies volontaires (vérité terrain) |
| `graph/graphframes_analysis.py` | GraphFrames : contrôles, motifs, degrés, règles d'alerte, exports, image |
| `graph/graphx_analysis.scala` | GraphX : VertexId Long, sous-graphe par tenant, degrés, composantes, pageRank |
| `graph/compare_degrees.py` | compare les degrés des deux bibliothèques |
| `jobs/export_dashboard.py` | Gold → JSON pour le dashboard |
| `dashboard/` | application Next.js |
| `run.ps1` | une commande par étape |
| `results/` | toutes les sorties à mettre dans le rapport |

---

## 4. Ce que fait chaque partie et ce qu'il faut savoir dire

### Partie 1
On voit 2 workers sur :8080 et `defaultParallelism = 4` (2 workers × 2 cœurs).
**À savoir dire** : le rôle de chaque composant (tableau ci-dessus) et deux limites de MapReduce : écriture disque
entre chaque étape (Spark garde en mémoire) ; batch uniquement, sans SQL ni streaming ni graphes (Spark unifie tout).

### Partie 2 (RDD)
- `reduceByKey` additionne d'abord localement dans chaque partition, puis fait le shuffle. C'est mieux que
  `groupByKey`, qui envoie toutes les valeurs sur le réseau.
- Le **panier moyen en un seul passage** : on transporte `(somme, nombre)` avec `aggregateByKey`, puis on divise.
- `takeOrdered(5, key=-n)` : top 5 sans trier tout le jeu de données.
- `toDebugString()` montre le lineage ; les indentations correspondent aux frontières de shuffle (stages).
- On a dédoublonné les 2 % de doublons avant de calculer, sinon le CA serait surestimé.

### Partie 3 (SQL)
- **Schéma explicite** : pas de lecture préalable pour deviner les types, et des types garantis.
- **BroadcastHashJoin** : la petite table (restaurants, 200 lignes) est copiée sur chaque executor, donc pas de
  shuffle. **SortMergeJoin** : les deux tables sont triées et shufflées (pour deux grosses tables).
- **UDF Python lente** : les données sortent de la JVM vers Python ligne par ligne, et Catalyst ne peut pas
  l'optimiser. `when/otherwise` reste dans la JVM.
- **explain(True)** montre 4 plans : *Parsed* → *Analyzed* → *Optimized* (Catalyst) → *Physical*.

### Partie 4 (Streaming)
Faire la démo avec 2 fenêtres : le producteur et la requête. Montrer les « Batch: 1, 2, 3… » dans la console. Pour
le watermark, prendre une ligne `[LATE 14.x min]` du producteur et expliquer qu'elle est rejetée par l'agrégation
(et pas une ligne en retard de 7 min).

### Partie 5 (Production)
La Gold n'apparaît qu'après environ 20 min (fenêtre de 10 min + watermark de 10 min) : c'est normal en mode
*append*. Démo de reprise : arrêter (Ctrl+C), attendre 2 min, relancer → la requête repart de `offsets/N`, le LAG du
groupe redescend à 0, et les comptages ne montrent aucun doublon.

### Partie 6 (Graphes)
- Identifiants préfixés par le tenant (`acme:u:0007`), donc pas de collision entre clients.
- **Motif** `(u)-[HAS_ROLE]->(r)-[CAN_ACCESS]->(res)` = les droits effectifs d'un utilisateur.
- **Accès sans permission** = arête ACCESSED sans chaîne de droits correspondante.
- **Degré** = nombre d'arêtes d'un sommet. Un utilisateur avec beaucoup de rôles a un out-degree élevé.
- **connectedComponents** : groupes de sommets reliés. Une ressource isolée forme sa propre composante.
- **pageRank** : importance d'un sommet selon les liens qui y mènent. C'est un indicateur de **structure**, pas
  une preuve de fraude (le rôle admin est naturellement central).
- **Isolation** : chaque analyse se fait sur le sous-graphe d'un tenant ; les liens inter-tenant sont listés
  séparément comme anomalies.
- **GraphX vs GraphFrames** : RDD/Scala/algorithmes itératifs contre DataFrame/Python/motifs déclaratifs. Les
  degrés obtenus sont identiques.

---

## 5. Questions probables en soutenance (avec réponse courte)

1. *Pourquoi Kafka et pas une écriture directe dans Spark ?* Découplage, durabilité, rejeu (offsets), parallélisme
   par partitions.
2. *Pourquoi 3 partitions ?* Pour lire en parallèle (jusqu'à 3 tâches source) ; l'ordre est garanti dans une
   partition, donc la clé est `order_id`.
3. *Différence entre transformation et action ?* Lazy contre exécution d'un job.
4. *Qu'est-ce qui crée un nouveau stage ?* Un shuffle (dépendance large : reduceByKey, join, groupBy).
5. *Pourquoi le DataFrame est-il plus rapide que le RDD ?* Catalyst + Tungsten, format colonnaire, pas d'objets
   Python.
6. *Que devient un événement en retard de 15 min ?* Avec un watermark de 10 min, il est ignoré par les agrégations
   avec état ; il reste quand même dans Bronze.
7. *Pourquoi le mode complete n'est-il pas adapté à un sink fichier ?* Il réécrit toute la table à chaque batch et
   n'est autorisé que pour les agrégations.
8. *Comment prouvez-vous qu'il n'y a ni perte ni doublon ?* Comptages Kafka vs Silver avant et après le
   redémarrage, 0 doublon, offsets du checkpoint égaux à ceux du consumer group.
9. *Pourquoi Delta pour la Gold ?* Transactions ACID, historique, écritures idempotentes en streaming.
10. *Quelle différence entre fenêtre sliding et tumbling ?* Les fenêtres sliding se chevauchent, donc un événement
    compte dans 2 fenêtres.
11. *Comment évitez-vous les collisions d'identifiants entre tenants ?* Identifiants préfixés par le tenant, avec
    un contrôle d'unicité dans le code.
12. *Pourquoi un VertexId Long dans GraphX ?* GraphX indexe les sommets par un entier 64 bits ; on le crée avec
    `zipWithIndex` sur les identifiants triés, ce qui le rend stable.
