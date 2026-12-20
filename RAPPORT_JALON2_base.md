# Base du rapport final — Parties 4, 5, 6 (+ réponses manquantes des Parties 1 et 2)

> Le rapport final fait **10 pages maximum pour les six parties**. Les chiffres `__` et les 📸 sont à remplacer par vos résultats.
> Le jalon 1 occupe environ 5 pages : condensez-le (tableaux, une capture par idée) pour laisser ~5 pages aux Parties 4 à 6.

## À remettre dans la Partie 1 (exigé par le sujet, absent du rapport du jalon 1) — 4 à 6 lignes
- **Driver** : exécute notre script PySpark (conteneur `jupyter`), construit le DAG, le découpe en stages et tâches.
- **Cluster Manager** : le Master standalone `spark://spark-master:7077`, qui alloue les cœurs/la mémoire des 2 Workers.
- **Executors** : processus sur les Workers qui exécutent les tâches sur les partitions et gardent le cache en mémoire.
- **SparkContext** : point d'entrée vers le cluster (création des RDD, connexion au Master).
- **Limites de MapReduce corrigées** : (1) écritures disque entre étapes → `cache()` en mémoire (Partie 2) ; (2) pas de SQL ni de streaming →
  Spark SQL (Partie 3) et Structured Streaming (Parties 4 et 5).

## À remettre dans la Partie 2 (exigé, absent du jalon 1) — 4 lignes
- **Shuffle** : `reduceByKey` doit regrouper les valeurs de même clé (la ville) sur la même partition → redistribution réseau entre Executors,
  qui coupe le job en 2 stages. Un combiner local réduit les données échangées : ici 3,0 KiB / 20 enregistrements (Stage 0 : 11,9 MiB lus en 17 s).
- **Tolérance aux pannes** : le lineage mémorise la chaîne de transformations de chaque RDD ; une partition perdue est recalculée à partir de
  ses parents, sans réplication.

## Partie 4 — Structured Streaming
**Modèle source → transformation → sink.** Le topic Kafka est vu comme une *table infinie* : chaque micro-batch ajoute des lignes à une table d'entrée
non bornée. La requête est écrite comme sur une table statique ; Spark l'exécute de façon incrémentale sur les nouvelles lignes et envoie le résultat
au sink (console, fichiers Bronze). 📸 micro-batches successifs.

**Micro-batch ou continu.** `trigger(processingTime="5 seconds")` : Spark traite par lots, latence d'environ 100 ms à quelques secondes, garantie exactly-once,
toutes les opérations (agrégations, jointures) disponibles. `trigger(continuous="1 second")` : traitement ligne à ligne, latence ~1 ms, mais mode expérimental,
garantie at-least-once, opérations limitées (pas d'agrégation) et peu de sinks. Nous utilisons le micro-batch.

**Modes de sortie.** `append` : seules les nouvelles lignes finales sont émises (avec une agrégation, une ligne n'est émise qu'après le watermark) ;
`update` : les lignes modifiées depuis le dernier batch ; `complete` : toute la table de résultat à chaque batch (agrégations uniquement ; état non borné).
Nous avons utilisé `append` (flux brut), `complete` (comptage ville/statut) et `update` (fenêtres avec watermark).

**Watermark de 10 minutes.** Le watermark vaut (plus grand `event_time` vu) − 10 min. Un événement dont l'`event_time` est plus ancien que le watermark est
ignoré pour les agrégations et son état est supprimé. *Exemple de vos logs* : événement `__` avec `event_time = __`, alors que le watermark valait `__` ;
`numRowsDroppedByWatermark` passe de `__` à `__`. Un retard de 15 min dépasse donc 10 min et l'événement est écarté ; un retard de 5 min serait intégré.
📸 lignes `[WATERMARK]`.

## Partie 5 — Pipeline de production
- **Dédoublonnage** : `withWatermark` puis `dropDuplicatesWithinWatermark(["order_id","status"])` (Spark 3.5). Contrairement à `dropDuplicates` sans colonne de temps,
  l'état est supprimé après le watermark : il reste borné. À indiquer comme choix justifié, car le sujet cite `dropDuplicates`.
- **Silver** : Parquet partitionné par `city` et `date`, jointure stream-static avec le référentiel (BroadcastHashJoin), colonne `distance_band` native.
- **Fenêtres** : tumbling 10 min (nb de commandes créées, livrées, CA) → Gold Delta ; glissante 10/5 min (taux d'annulation = CANCELLED / CREATED) ;
  session 5 min par livreur (durée = fin − début − 5 min d'inactivité). En streaming, `session_window` n'accepte que `append` : une session n'est émise
  qu'une fois fermée ; nous avons donc calculé les durées en batch sur Silver (`part5_sessions_batch.py`).
- **Delta Gold** : relu en batch, `DESCRIBE HISTORY` : 📸 versions, opérations `STREAMING UPDATE`.
- **Reprise** : comptage avant `__` lignes / après `__` lignes, doublons `0`/`0` ; offsets du checkpoint avant (`__`) et après (`__`) ; fin d'un batch = début du suivant.
- **Consumer groups** : Spark ne valide pas ses offsets dans `__consumer_offsets` : il les inscrit dans le checkpoint (`offsets/`, `commits/`). `kafka-consumer-groups.sh`
  ne montre que les groupes qui valident leurs offsets (ici `demo-group`, 📸) ; il ne reflète donc pas la progression du pipeline Spark.
- **Exactly-once** : (1) source rejouable : Kafka conserve les messages, adressés par (partition, offset) ; (2) le checkpoint enregistre les offsets du batch
  avant traitement (`offsets/`) puis sa validation (`commits/`) ; (3) sinks idempotents/transactionnels : le sink fichier tient un journal `_spark_metadata`,
  Delta un journal de transactions. Après panne, un batch non validé est rejoué à l'identique sans doubler les écritures. Le sink console n'est pas durable :
  rien n'est stocké ni transactionnel, un batch rejoué est simplement ré-affiché.

## Partie 6 — GraphX et GraphFrames
- **Modèle** : sommets `id` (préfixé par le tenant, ex. `T1:U-007`), `tenant_id`, `type` (USER, ROLE, RESOURCE), `name` ; arêtes `src`, `dst`, `relationship`
  (HAS_ROLE, CAN_ACCESS, ACCESSED), `tenant_id`. 198 sommets et 792 arêtes (3 tenants). Aucun identifiant en collision (vérifié).
- **GraphFrames** : motif `(u)-[e1]->(r); (r)-[e2]->(res)` : chaînes utilisateur → rôle → ressource ; degrés ; règles d'alerte à seuils explicites :
  plus de 3 rôles ; ressource consultée par plus de 50 % des utilisateurs du tenant ; toute relation inter-tenant ; accès sans chemin rôle → ressource.
- **GraphX** : `VertexId` (Long) par `zipWithIndex`, `subgraph` par tenant, `degrees`, `connectedComponents`, `pageRank`. 
- **Comparaison** : GraphX = API RDD/Scala, identifiants Long à gérer, algorithmes clé en main ; GraphFrames = DataFrames/PySpark, identifiants texte, requêtes de motifs
  déclaratives, jointures SQL. Degrés identiques sur T1 (`__` différences). Temps : GraphFrames `__` s (motifs + degrés), GraphX `__` s (degrés + composantes + PageRank,
  démarrage de spark-shell inclus) : mesures non équivalentes, à ne pas lire comme un classement.
- **Centralité** : PageRank et degré mesurent la structure (ressources très reliées), pas une fraude ; une ressource centrale est souvent normale.
- **Isolation** : `__` relation(s) inter-tenant détectée(s) (T3 → T1) ; règles validées sur les anomalies injectées (U-007, RES-003, 2 liens T3 → T1).
- **Limites** : données synthétiques, 3 tenants ; seuils choisis à la main ; GraphFrames/GraphX sur de petits graphes ne montrent pas le passage à l'échelle.
- **Versions** : Spark 3.5.3, Scala 2.12, GraphFrames 0.8.4-spark3.5-s_2.12 (`spark.jars.packages`), Delta 3.2.0, lancement GraphX : `sh scripts/run_graphx.sh`.
