# Plateforme Big Data pour un SaaS multi-tenant
### Projet Écosystème Big Data 2, EMSI 5e année, 2026–2027
**Binôme :** _Nom 1_, _Nom 2_ · **Dépôt :** _lien GitHub_

> Trame du rapport (10 pages max). Les parties théoriques sont rédigées ; remplacer chaque `[CAPTURE …]` par la
> capture demandée et chaque `[RESULTAT …]` par le tableau correspondant du dossier `results/`.
> Pour l'export PDF : ouvrir ce fichier dans VS Code (extension « Markdown PDF ») ou passer par Pandoc.

---

## 1. Architecture et positionnement (Partie 1)

Chaîne : `producer.py → Kafka (orders, 3 partitions) → Spark Structured Streaming → MinIO (Bronze → Silver → Gold)
→ export JSON → Next.js`, plus l'analyse de graphes (GraphFrames, GraphX) sur `lake/silver/graph`.
Le SaaS transactionnel (Next.js + PostgreSQL) n'est pas sollicité par l'analytique : les événements sont découplés
par Kafka et toutes les agrégations sont faites dans le lac.

**Rôles dans notre déploiement**
- **Driver** : le processus `spark-submit` / `spark-shell` lancé dans le conteneur `jupyter`. Il exécute le
  `main`, construit le DAG, le découpe en stages et en tâches, les planifie, puis collecte les résultats
  (`collect`, `show`). Pour le streaming, c'est lui qui gère les micro-batches et écrit le checkpoint.
- **Cluster Manager** : le **Spark Master standalone** (`spark://spark-master:7077`). Il connaît les ressources des
  workers et attribue des executors aux applications (2 workers × 2 cœurs, 2 Go).
- **Workers / Executors** : chaque worker lance des JVM executors (1 cœur, 1 Go) qui exécutent les tâches, gardent
  les partitions en cache et écrivent les données de shuffle. `sc.defaultParallelism` = 4 = cœurs alloués.
- **SparkContext** (encapsulé dans la `SparkSession`) : point d'entrée qui se connecte au Master, demande les
  executors, crée les RDD et diffuse la configuration (S3A, Delta).

[RESULTAT results/part1_cluster.txt] · [CAPTURE Spark Master UI avec 2 workers ALIVE] · [CAPTURE MinIO bucket lake]

**Deux limites de MapReduce corrigées par Spark, appliquées au projet**
1. *Écriture sur disque entre chaque étape* : un job MapReduce matérialise ses résultats dans HDFS avant l'étape
   suivante. Le calcul « dédoublonnage → filtre → CA → panier moyen → top 5 » demanderait plusieurs jobs chaînés.
   Spark enchaîne ces transformations en mémoire dans un seul DAG et réutilise `delivered.cache()`.
2. *Batch uniquement, et pas d'API de haut niveau* : MapReduce ne sait pas traiter un flux continu, et n'offre ni
   SQL ni graphes. Spark unifie batch (RDD/SQL), streaming (Structured Streaming depuis Kafka) et graphes
   (GraphX/GraphFrames) avec le même moteur, ce qui est indispensable pour nos KPI à 10 minutes.

## 2. SparkCore et RDD (Partie 2)

[RESULTAT results/part2_results.md : tableau CA / panier moyen par ville + top 5]

- **Transformations (lazy)** : `textFile`, `map`, `filter`, `reduceByKey`, `aggregateByKey`, `mapValues`,
  `values`, `cache`. Elles ne font qu'enrichir le lineage.
- **Actions** : `count`, `collect`, `takeOrdered`. Chacune déclenche un job.
- **DAG et stages** : [CAPTURE DAG Spark UI]. Le job de `basket.collect()` comporte **3 stages** (le premier apparaît « skipped » dans la Spark UI : ses fichiers de shuffle ont déjà été produits par le `dedup.count()` précédent) : un premier stage
  (lecture, `json.loads`, `map` de dédoublonnage) jusqu'au shuffle de `reduceByKey`, un deuxième (filtre DELIVERED,
  `aggregateByKey` côté map) et un dernier qui lit le shuffle. Chaque `reduceByKey` / `aggregateByKey` crée une
  **frontière de stage**.
- **Shuffle** : `reduceByKey` doit réunir toutes les valeurs d'une même clé (ville) sur la même partition. Chaque
  tâche fait d'abord une **combinaison locale** (map-side combine), écrit ses blocs partitionnés par hash de la clé
  sur le disque local, puis les tâches du stage suivant les récupèrent par le réseau. C'est l'étape la plus coûteuse
  (I/O, sérialisation, réseau), d'où l'intérêt de `reduceByKey` par rapport à `groupByKey`.
- **Tolérance aux pannes par le lineage** : un RDD ne stocke pas ses données mais la manière de les calculer
  (`toDebugString`). Si un executor tombe, Spark recalcule seulement les partitions perdues en rejouant les
  transformations depuis la source (MinIO) ou depuis les fichiers de shuffle encore présents, sans réplication des
  données intermédiaires.

## 3. Spark SQL et DataFrames (Partie 3)

[RESULTAT results/part3_results.md]

- **Schéma explicite** : il évite la passe d'inférence sur tout le fichier et garantit les types (`TimestampType`
  pour `event_time`, réutilisé par `from_json` en streaming).
- **Jointure et `explain(True)`** : [RESULTAT extraits de results/part3_explain_join.txt]
  - *Parsed / Analyzed Logical Plan* : l'arbre de la requête, puis résolu avec le schéma.
  - *Optimized Logical Plan* (Catalyst) : **predicate pushdown** du filtre `status = 'DELIVERED'`, **column
    pruning** (seules les colonnes utiles sont lues), filtres `isnotnull(restaurant_id)` ajoutés.
  - *Physical Plan* : **BroadcastHashJoin** parce que `restaurants` (200 lignes) est sous
    `spark.sql.autoBroadcastJoinThreshold` (10 Mo) : la petite table est diffusée à chaque executor et la grande
    n'est pas shufflée. En désactivant le seuil, on obtient un **SortMergeJoin** (shuffle + tri des deux côtés),
    en principe plus lent. Sur nos 200 restaurants, les deux stratégies sont dans le bruit de mesure (0,38 s et 0,27 s) : l'avantage du broadcast (pas de shuffle de la grande table) n'apparaît qu'avec des volumes plus importants.
- **UDF vs `when/otherwise`** : l'UDF Python apparaît comme `BatchEvalPython` : chaque ligne est sérialisée,
  envoyée à un processus Python, puis renvoyée à la JVM. Elle est opaque pour Catalyst (pas d'optimisation) et casse
  le *whole-stage codegen*. `when/otherwise` est une expression native compilée en bytecode JVM par Tungsten, donc
  plus rapide (mesures sur 150 000 lignes, meilleur de 3 essais : **9,77 s** pour l'UDF contre **6,16 s** pour `when/otherwise`, soit environ 37 % de moins).
- **RDD vs DataFrame vs Dataset**

| | RDD | DataFrame | Dataset (Scala/Java) |
|---|---|---|---|
| Typage | objets Python/JVM, vérifiés à l'exécution | lignes avec schéma, vérifiées à l'analyse | typé à la compilation |
| Optimisation | aucune (le code utilisateur est opaque) | Catalyst + Tungsten (codegen, format binaire) | Catalyst + Tungsten (avec encoders) |
| En PySpark | oui | oui | non (le DataFrame est un `Dataset[Row]`) |
| Temps mesuré (CA par ville, meilleur de 3) | 0,94 s | 0,60 s (API) / 0,51 s (SQL) | n/a |

  Le DataFrame est plus rapide : lecture en colonnes, pas de désérialisation en objets Python, plan optimisé.
  Le RDD reste utile pour un contrôle fin (fonctions arbitraires, `aggregateByKey`).

[CAPTURE DAG et stages de la Partie 3, onglet SQL avec BroadcastHashJoin] · [CAPTURE Parquet partitionné city=... dans MinIO]

## 4. Structured Streaming (Partie 4)

[CAPTURE console : plusieurs micro-batches successifs] · [CAPTURE comptage complete] · [CAPTURE fichiers JSON dans bronze/orders_raw]

- **Modèle source → transformation → sink (table infinie)** : chaque message Kafka est une nouvelle ligne ajoutée
  à une table non bornée. La requête est écrite comme une requête batch sur cette table ; Spark la rend
  **incrémentale** : à chaque déclencheur, il ne lit que les nouveaux offsets, met à jour l'état (agrégations) et
  écrit le résultat dans le sink selon le mode de sortie.
- **Micro-batch vs continu** : `trigger(processingTime="10 seconds")` regroupe les nouvelles données toutes les 10 s
  dans un petit job batch (latence d'environ 100 ms à quelques secondes, toutes les opérations, exactly-once).
  `trigger(continuous="1 second")` (expérimental) lance des tâches longues qui traitent chaque enregistrement dès son
  arrivée (latence d'environ 1 ms) mais seulement pour les projections/sélections, sans agrégation, et avec une
  garantie at-least-once.
- **Modes de sortie** : `append` écrit uniquement les lignes nouvelles et définitives (flux brut, fenêtres closes par
  le watermark) ; `update` écrit les lignes du résultat modifiées pendant le batch ; `complete` réécrit toute la
  table résultat à chaque batch (agrégation sans watermark, adaptée à la console, pas à un gros sink).
- **Watermark de 10 minutes** : watermark = `max(event_time vu) − 10 min`. Un événement plus ancien que le watermark
  est ignoré par les opérateurs avec état, et l'état des fenêtres antérieures est purgé.
  *Exemple tiré de nos logs* : [copier une ligne de `results/producer_late_events.log`, par exemple
  `event_time=12:01:10 delay_min=14.2`]. Au moment de son arrivée, `max(event_time)` vaut environ 12:15:20, donc
  le watermark vaut environ 12:05:20 > 12:01:10 : l'événement est **rejeté** par l'agrégation fenêtrée
  (`rows_dropped_by_watermark` > 0 dans `results/part4_progress.jsonl` pour les batches 66 à 69 de notre exécution : 3, 3, 1 et 5 lignes rejetées, watermark à 23:55:19 puis 23:55:49). Un événement en retard de
  7 min, lui, est encore intégré : sa fenêtre est mise à jour (mode update).

## 5. Pipeline de production (Partie 5)

- Dédoublonnage `dropDuplicatesWithinWatermark(["order_id","status"])` : l'état des clés vues est conservé tant que
  le watermark (10 min) ne l'a pas dépassé.
- Jointure stream-static avec `restaurants` (broadcast) et ajout de `distance_band`. Silver en Parquet partitionné
  `city/date`.
- Fenêtres : **tumbling** 10 min (commandes et CA) dans Delta `gold/kpi_city_10min` ; **sliding** 10 min / 5 min
  (taux d'annulation) ; **session** 5 min d'inactivité par `courier_id` (durée de travail d'un livreur).

[CAPTURE DESCRIBE HISTORY] · [RESULTAT results/part5_check_*.md] · [CAPTURE kafka-consumer-groups --describe avant/après]
· [CAPTURE contenu du dossier checkpoints/silver_orders_clean/offsets]

**Reprise après arrêt** : après l'arrêt, le producteur a continué pendant 2 minutes (environ 3 260 messages, 20 par seconde). Au
redémarrage, Spark lit le dernier fichier `offsets/N` et le dernier `commits/N` : si le batch N est commité, il
repart de ses `endOffsets`, sinon il **rejoue** le batch N avec exactement les mêmes offsets. Le groupe
`orders-pipeline` montre un LAG de 1 109 / 1 083 / 1 073 sur les 3 partitions juste avant le redémarrage ; les 3 premiers micro-batches de reprise traitent 4 438, 2 051 puis 1 849 messages (environ 4 min 15 s au total), puis le LAG revient au niveau normal (environ 200 par partition, soit la durée d'un trigger). Tableau des comptages
avant/après : [RESULTAT results/part5_recovery_counts.csv] : **0 doublon dans Silver**, aucun message perdu
(les seules absences sont les événements arrivés au-delà du watermark, rejetés volontairement).

Résultats mesurés : avant l'arrêt, 32 787 messages Kafka (dont 605 doublons volontaires), 31 810 lignes Silver, **0 doublon** ; 187 paires absentes, toutes arrivées avec 14,8 à 15 min de retard (au-delà du watermark). Après le redémarrage : 60 867 messages, 58 864 lignes Silver, **0 doublon**, 551 absences de même nature.

**Incident réel pendant les tests** : 20 minutes après la reprise, une résolution DNS transitoire de `kafka` dans le réseau Docker a fait échouer les 4 tentatives d'une tâche, ce qui a arrêté la requête. Le pipeline a donc été doté d'une boucle de supervision qui relance une requête arrêtée sur erreur à partir de son checkpoint. Relancé manuellement après l'incident, le pipeline a repris au batch 69 et rattrapé 11 270 messages sans doublon : c'est exactement le mécanisme checkpoint + source rejouable décrit plus haut.

**Garantie exactly-once**
1. *Source rejouable* : Kafka conserve les messages ; on peut relire n'importe quel intervalle d'offsets.
2. *Checkpoint (WAL)* : avant chaque batch, le driver écrit les offsets prévus (`offsets/`) ; après l'écriture du
   sink, il écrit `commits/`. L'état des agrégations est versionné dans `state/`.
3. *Sink idempotent ou transactionnel* : le sink fichier (Parquet) n'expose que les fichiers listés dans
   `_spark_metadata` pour un batch donné ; Delta enregistre chaque batch comme une transaction atomique
   identifiée par (`queryId`, `batchId`). Un batch rejoué n'est donc jamais écrit deux fois.

Le **sink console** n'offre pas cette garantie : il imprime sans transaction ni trace des batches déjà affichés.
Après une panne, un batch rejoué est réaffiché (at-least-once), et rien n'est persistant.

## 6. Analyse de graphes (Partie 6)

**Modèle** : sommets `id` (`<tenant>:u:0001`, `<tenant>:r:admin`, `<tenant>:res:001`), `tenant_id`, `type`,
`name`, `attribute` (sensibilité) ; arêtes `src`, `dst`, `relationship` ∈ {HAS_ROLE, CAN_ACCESS, ACCESSED},
`tenant_id`, `weight`. Les identifiants préfixés par le tenant empêchent toute collision (contrôle `dup_ids = 0`).
4 tenants, environ 500 sommets et 1 900 arêtes. Anomalies injectées et documentées dans `data/graph/injected_anomalies.json`.

[CAPTURE results/part6_subgraph_acme_u0007.png] · [RESULTAT results/part6_graphframes.md]

- **GraphFrames** : motif `find("(u)-[e1]->(r); (r)-[e2]->(res)")` pour les chaînes utilisateur → rôle → ressource
  (droits effectifs), motif ACCESSED sans chaîne (accès « fantôme »), `inDegrees`/`outDegrees`, contrôle des
  arêtes inter-tenant.
- **GraphX** : `VertexId` = rang de l'identifiant trié (`zipWithIndex`, stable), `Graph(verticesRDD, edgesRDD)`,
  `subgraph` par tenant, puis `degrees`, `connectedComponents`, `pageRank(0.0001)`. [RESULTAT results/part6_graphx.md]
- **Comparaison** : [RESULTAT results/part6_degree_comparison.md] : degrés identiques sur chaque sous-graphe de
  tenant. API : GraphFrames est déclaratif (DataFrames, motifs, accessible en Python, optimisé par Catalyst) ;
  GraphX est impératif (RDD, Scala, `Pregel`, algorithmes itératifs natifs). Temps des degrés sur les 4 sous-graphes : **50,9 s** avec GraphFrames (une suite de jointures DataFrame par tenant) contre **8,8 s** avec GraphX (somme des 4 `degrees`, sur un graphe déjà en cache). `connectedComponents` (4 à 9 s) et `pageRank` (environ 4 s) par tenant n'ont été calculés qu'avec GraphX.
- **Règles d'alerte (seuils explicites)** : ≥ 4 rôles par utilisateur ; ressource autorisée à plus de 60 % des
  utilisateurs du tenant ; in-degree ACCESSED > moyenne + 3σ du tenant ; toute arête inter-tenant non listée comme
  autorisée ; tout accès observé sans chaîne d'autorisation. Rappel sur les anomalies injectées : **6/6**. 12 alertes supplémentaires, toutes issues de la règle « ressource autorisée à plus de 60 % des utilisateurs » : le seuil est trop sensible, car les rôles `viewer`/`analyst` donnent légitimement accès à des ressources communes. Avec un seuil à 0,85, il ne resterait que 3 alertes de ce type (acme:res:020, umbrella:res:020 et la ressource injectée globex:res:013).
  Les autres alertes (par exemple le rôle `admin`, très central) sont des **structures** à examiner, pas des
  preuves de fraude : une forte centralité pageRank traduit une position dans le graphe, pas un comportement
  malveillant.
- **Isolation** : chaque analyse se fait sur le sous-graphe d'un tenant (`filterVertices` / `subgraph`), et les
  sorties sont partitionnées `tenant_id=...`. Les liens inter-tenant sont détectés à part.
- **Limites** : données synthétiques ; seuils fixés à la main ; pageRank sensible à la taille des tenants ;
  GraphFrames 0.8.4 lié à Spark 3.5 / Scala 2.12.

## 7. Mesures

| Mesure | Valeur | Source |
|---|---|---|
| Débit d'entrée / de traitement streaming (Silver) | 19,0 / 25,1 lignes/s (médiane) | `results/part5_progress.jsonl` |
| Durée d'un micro-batch (médiane) | Silver 24,6 s ; Gold tumbling 69 s (4 requêtes sur 3 cœurs) | idem |
| Latence de bout en bout (event_time → Gold) | environ fenêtre (10 min) + watermark (10 min) + trigger | conception |
| Temps des requêtes batch (RDD / DataFrame / SQL) | voir tableau Partie 3 | `results/part3_results.md` |
| Reprise après panne | arrêt de 2 min : rattrapage d'environ 8 300 messages en 4 min 15 s ; 0 doublon ; 60 867 messages Kafka, 58 864 lignes Silver | `results/part5_recovery_counts.csv` |

## 8. Conclusion
_À rédiger : ce qui fonctionne, difficultés rencontrées (versions, S3A, watermark), pistes (Kafka multi-broker,
Schema Registry, dashboard en lecture directe de Delta)._
