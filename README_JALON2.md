# Jalon 2 : Parties 4, 5 et 6 (streaming, GraphFrames, GraphX)

Plateforme Big Data pour un SaaS multi-tenant : Kafka, Spark Structured Streaming, Delta Lake, GraphFrames et GraphX.
Ce guide complète le [README.md](README.md) du Jalon 1 (Parties 1 à 3).

## Prérequis
- Docker Desktop (Windows, WSL2) avec au moins 8 Go de RAM alloués à Docker
- Git et PowerShell
- Le `docker-compose.yml` du dépôt (Kafka KRaft, Spark Master + 2 Workers, MinIO, Jupyter)

## Versions et paquets
| Composant | Version |
|---|---|
| Spark / Scala (image `apache/spark:3.5.3-python3`) | 3.5.3 / 2.12 |
| Connecteur Kafka | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` |
| Delta Lake | `io.delta:delta-spark_2.12:3.2.0` |
| GraphFrames | `graphframes:graphframes:0.8.4-spark3.5-s_2.12` |
| GraphX | inclus dans Spark (aucun ajout) |

Les paquets sont téléchargés automatiquement au premier lancement (`spark.jars.packages`) puis mis en cache.
Le premier lancement peut donc être plus long.

## 0. Installation
Depuis le dossier du projet (celui qui contient `docker-compose.yml`), dans PowerShell :

```powershell
git clone https://github.com/Aya-5-prog/bigdata2-jalon1.git
cd bigdata2-jalon1
docker compose up -d --build
docker compose ps
```

Pour les commandes `mc` (MinIO), définir ce raccourci dans chaque nouvelle fenêtre PowerShell
(le nom du réseau doit correspondre à `docker network ls`) :

```powershell
function mc { docker run --rm --network bigdata2_default -e MC_HOST_local=http://minioadmin:minioadmin@minio:9000 cgr.dev/chainguard/minio-client:latest @args }
```

Créer le bucket si besoin : `mc mb --ignore-existing local/lake`.
Les fichiers `data/orders_history.jsonl` et `data/restaurants.json` sont dans le dépôt ; le référentiel est chargé dans
`lake/reference/restaurants.json` comme au Jalon 1.

## Partie 4 : Structured Streaming
**Fenêtre PowerShell A (producteur, à laisser ouverte) :**
```powershell
docker compose exec jupyter python3 /workspace/data/producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --out /workspace/data
```
**Fenêtre B (Spark) :**
```powershell
docker compose exec -e DURATION=420 jupyter python3 /workspace/scripts/part4_streaming.py
```
Pendant l'exécution :
- la console affiche les micro-batches successifs et le tableau `complete` par ville et statut ;
- les lignes `[WATERMARK]` donnent min / max / watermark de `eventTime` et `numRowsDroppedByWatermark` ;
- événement en retard : dans une 3e fenêtre, lancer
  `docker compose exec jupyter python3 /workspace/data/producer.py --mode late-test --bootstrap kafka:9092 --out /workspace/data`.
  L'événement à 15 minutes de retard n'est pas compté et `numRowsDroppedByWatermark` augmente ;
- Spark UI : http://localhost:4040/StreamingQuery.

Couche Bronze : `mc ls --recursive local/lake/bronze/orders_raw/`

## Partie 5 : Pipeline de production
Garder le producteur actif (fenêtre A). Le Gold (mode append) n'écrit une fenêtre qu'une fois le watermark dépassé :
compter **15 à 20 minutes** avant les premières lignes.

1. Premier passage (25 min) :
   ```powershell
   docker compose exec -e DURATION=1500 jupyter python3 /workspace/scripts/part5_pipeline.py
   ```
2. Comptage **avant** (Silver, doublons, table Gold, `DESCRIBE HISTORY`) :
   ```powershell
   docker compose exec jupyter python3 /workspace/scripts/part5_check.py avant
   ```
3. Offsets du checkpoint :
   ```powershell
   mc ls local/lake/checkpoints/silver_orders_clean/offsets/
   mc cat local/lake/checkpoints/silver_orders_clean/offsets/<DERNIER_NUMERO>
   ```
4. Laisser le producteur tourner 2 minutes sans le pipeline, puis redémarrer :
   ```powershell
   docker compose exec -e DURATION=300 jupyter python3 /workspace/scripts/part5_pipeline.py
   ```
   Le premier batch après reprise lit à partir de l'offset de fin du dernier batch précédent (lignes `[SILVER] startOffset/endOffset`).
5. Comptage **après** et comparaison avec Kafka :
   ```powershell
   docker compose exec jupyter python3 /workspace/scripts/part5_check.py apres
   mc ls local/lake/checkpoints/silver_orders_clean/offsets/
   docker compose exec kafka /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell --bootstrap-server kafka:9092 --topic orders --time -1
   ```
   Résultat attendu : `silver_doublons` = 0 avant et après, et le nombre de lignes de Silver a augmenté.
6. Consumer groups. Spark gère ses offsets dans le checkpoint et n'apparaît pas comme groupe consommateur ;
   pour comparer, on crée un groupe classique puis on le décrit :
   ```powershell
   docker compose exec kafka sh -c "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic orders --group demo-group --from-beginning --max-messages 50 > /dev/null"
   docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group demo-group
   docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
   ```
7. Sessions de livreurs, calculées en batch sur Silver (en streaming, `session_window` n'accepte que le mode append) :
   ```powershell
   docker compose exec jupyter python3 /workspace/scripts/part5_sessions_batch.py
   ```
8. Vue d'ensemble des couches : `mc ls --recursive local/lake/`

Pour repartir de zéro : `mc rm --recursive --force local/lake/checkpoints/ local/lake/silver/orders_clean/ local/lake/gold/`

## Partie 6 : GraphFrames et GraphX
```powershell
docker compose exec jupyter python3 /workspace/scripts/part6_prepare.py
docker compose exec jupyter python3 /workspace/scripts/part6_graphframes.py
docker compose exec jupyter sh /workspace/scripts/run_graphx.sh
docker compose exec jupyter python3 /workspace/scripts/part6_compare.py T1
```

- `part6_prepare.py` génère les sommets (users, roles, resources) et les arêtes (`HAS_ROLE`, `CAN_ACCESS`, `ACCESSED`) avec `tenant_id`.
- `part6_graphframes.py` : `GraphFrame(vertices, edges)`, motifs `find()` utilisateur → rôle → ressource, degrés, contrôle inter-tenant.
- `run_graphx.sh` lance `scripts/part6_graphx.scala` : <COMPLÉTER : commande exacte, par exemple `spark-shell --master ... -i part6_graphx.scala`>. Calcule `degrees`, `connectedComponents` et `pageRank` par tenant.
- `part6_compare.py` rapproche les degrés GraphX et GraphFrames sur un même sous-graphe.

Sorties : `results/part6_subgraph_T1.png` (visualisation), `results/part6_dashboard_metrics.json` (métriques pour le tableau de bord Next.js),
`lake/gold/graph_analysis/` (Parquet séparé par tenant).

Anomalies injectées, pour valider les règles : `T1:U-007` cumule 6 rôles ; `T2:RES-003` est consultée par environ 85 % des utilisateurs de T2 ;
deux accès de T3 vers des ressources de T1.

Si `import graphframes` échoue (`ModuleNotFoundError`), le module Python est dans le jar téléchargé. Lancer une fois
`part6_graphframes.py` (il télécharge le jar, puis échoue), puis :
```powershell
docker compose exec jupyter python3 /workspace/scripts/fix_graphframes.py
```
et relancer `part6_graphframes.py`.

## Mémoire
Les applications streaming limitent leurs cœurs (`spark.cores.max=3`) et prennent 1 Go par Executor.
Éviter de lancer deux scripts lourds en même temps. `docker stats --no-stream` montre la consommation ;
si un conteneur s'arrête, vérifier `docker compose ps`.

## Environnement de test
Pipeline exécuté sur Docker Desktop (Windows). Les sorties des exécutions sont dans les fichiers `sortie_*.txt` et dans `results/`.
