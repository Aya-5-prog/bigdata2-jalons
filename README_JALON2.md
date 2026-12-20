# Jalon 2 : Parties 4, 5 et 6 — guide de lancement

Les commandes se lancent depuis le dossier du projet (celui qui contient `docker-compose.yml`), dans PowerShell.
Pour les commandes `mc` (MinIO), définissez d'abord ce raccourci dans chaque nouvelle fenêtre PowerShell :

```powershell
function mc { docker run --rm --network bigdata2_default -e MC_HOST_local=http://minioadmin:minioadmin@minio:9000 cgr.dev/chainguard/minio-client:latest @args }
```

## Versions et paquets (à citer dans le rapport)
| Composant | Version |
|---|---|
| Spark / Scala (image `apache/spark:3.5.3-python3`) | 3.5.3 / 2.12 |
| Connecteur Kafka | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` |
| Delta Lake | `io.delta:delta-spark_2.12:3.2.0` |
| GraphFrames | `graphframes:graphframes:0.8.4-spark3.5-s_2.12` |
| GraphX | inclus dans Spark (aucun ajout) |

Les paquets sont téléchargés automatiquement au premier lancement (`spark.jars.packages`), puis mis en cache.

## 0. Installation des fichiers du jalon 2
1. Décompressez le zip **dans votre dossier du projet** en acceptant de remplacer `scripts/common.py` et `Dockerfile.jupyter`.
   `data/producer.py` est aussi remplacé (nouveau mode `late-test`). Les scripts des Parties 1 à 3 continuent de fonctionner.
2. Reconstruisez Jupyter (seule la dernière couche est refaite, quelques minutes) :
   ```powershell
   docker compose up -d --build jupyter
   docker compose up -d
   docker compose ps
   ```
   Si le bucket `lake` a disparu : `mc mb --ignore-existing local/lake`.
3. Les fichiers `data/orders_history.jsonl` et `data/restaurants.json` existent déjà. Si le dossier `lake/reference/restaurants.json`
   n'est plus dans MinIO, rechargez-le (même commande qu'au jalon 1).

## Partie 4 — Structured Streaming
**Fenêtre PowerShell A (producteur, laissez-la ouverte) :**
```powershell
docker compose exec jupyter python3 /workspace/data/producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --out /workspace/data
```
**Fenêtre B (Spark) :**
```powershell
docker compose exec -e DURATION=420 jupyter python3 /workspace/scripts/part4_streaming.py
```
Pendant l'exécution :
- 📸 plusieurs micro-batches successifs dans la console (`Batch: 12`, `Batch: 13`...), et le tableau `complete` par ville/statut ;
- 📸 les lignes `[WATERMARK]` (min / max / watermark de `eventTime`, `numRowsDroppedByWatermark`) ;
- événement en retard : dans une 3e fenêtre, envoyez `docker compose exec jupyter python3 /workspace/data/producer.py --mode late-test --bootstrap kafka:9092 --out /workspace/data` ; l'événement à 15 min de retard n'est pas compté, le compteur `numRowsDroppedByWatermark` augmente. Notez l'identifiant affiché pour l'expliquer dans le rapport ;
- 📸 http://localhost:4040/StreamingQuery (onglet « Structured Streaming »).

Ensuite : `mc ls --recursive local/lake/bronze/orders_raw/` → 📸 fichiers JSON de la couche Bronze.

## Partie 5 — Pipeline de production
Gardez le producteur actif (fenêtre A). Le Gold (mode append) n'écrit une fenêtre qu'une fois le watermark dépassé : comptez **15 à 20 minutes** avant les premières lignes.

1. Premier passage (25 min) :
   ```powershell
   docker compose exec -e DURATION=1500 jupyter python3 /workspace/scripts/part5_pipeline.py
   ```
2. À la fin (le pipeline s'arrête seul), comptage **avant** :
   ```powershell
   docker compose exec jupyter python3 /workspace/scripts/part5_check.py avant
   ```
   📸 Silver (lignes, doublons = 0), table Gold, `DESCRIBE HISTORY`.
3. Contenu des offsets du checkpoint (📸) :
   ```powershell
   mc ls local/lake/checkpoints/silver_orders_clean/offsets/
   mc cat local/lake/checkpoints/silver_orders_clean/offsets/<DERNIER_NUMERO>
   ```
4. **Laissez le producteur tourner 2 minutes sans le pipeline**, puis redémarrez :
   ```powershell
   docker compose exec -e DURATION=300 jupyter python3 /workspace/scripts/part5_pipeline.py
   ```
   Le premier batch après reprise doit lire à partir de l'offset de fin du dernier batch d'avant (lignes `[SILVER] startOffset/endOffset`).
5. Comptage **après**, et comparaison avec Kafka :
   ```powershell
   docker compose exec jupyter python3 /workspace/scripts/part5_check.py apres
   mc ls local/lake/checkpoints/silver_orders_clean/offsets/
   docker compose exec kafka /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell --bootstrap-server kafka:9092 --topic orders --time -1
   ```
   Preuve attendue : `silver_doublons` = 0 avant et après, et le nombre de lignes de Silver a augmenté.
6. Consumer groups (📸 obligatoire). Spark gère ses offsets dans le checkpoint et n'apparaît pas comme groupe consommateur ; pour comparer,
   créez un groupe classique puis décrivez-le :
   ```powershell
   docker compose exec kafka sh -c "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic orders --group demo-group --from-beginning --max-messages 50 > /dev/null"
   docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group demo-group
   docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
   ```
7. Sessions de livreurs, calculées en batch sur Silver (en streaming, `session_window` n'accepte que le mode append et une session
   ne se ferme que quand le livreur est inactif 5 min) :
   ```powershell
   docker compose exec jupyter python3 /workspace/scripts/part5_sessions_batch.py
   ```
8. `mc ls --recursive local/lake/` → 📸 couches Bronze, Silver et Gold.

Pour repartir de zéro : `mc rm --recursive --force local/lake/checkpoints/ local/lake/silver/orders_clean/ local/lake/gold/`.

## Partie 6 — GraphFrames et GraphX
```powershell
docker compose exec jupyter python3 /workspace/scripts/part6_prepare.py
docker compose exec jupyter python3 /workspace/scripts/part6_graphframes.py
docker compose exec jupyter sh /workspace/scripts/run_graphx.sh
docker compose exec jupyter python3 /workspace/scripts/part6_compare.py T1
```
Résultats : `results/part6_subgraph_T1.png` (visualisation), `results/part6_dashboard_metrics.json` (métriques pour le tableau de bord),
`lake/gold/graph_analysis/` (Parquet par tenant). 📸 : modèle du graphe (tableaux sommets/arêtes), motif `find()`, sortie GraphX,
relations inter-tenant, comparaison des degrés, `mc ls --recursive local/lake/gold/graph_analysis/`.

Anomalies injectées (pour valider les règles) : `T1:U-007` cumule 6 rôles ; `T2:RES-003` est consultée par ~85 % des utilisateurs de T2 ;
deux accès de T3 vers des ressources de T1.

Si `import graphframes` échoue (`ModuleNotFoundError`), le module Python est dans le jar téléchargé. Lancez une fois
`part6_graphframes.py` (il télécharge le jar, puis échoue), puis :
```powershell
docker compose exec jupyter python3 /workspace/scripts/fix_graphframes.py
```
et relancez `part6_graphframes.py`.

## Mémoire
Les applications streaming limitent leurs cœurs (`spark.cores.max=3`) et prennent 1 Go par Executor. Évitez de lancer deux scripts lourds en même temps.
`docker stats --no-stream` montre la consommation ; si un conteneur s'arrête, vérifiez `docker compose ps`.

## Ce qui a été testé avant livraison
Testé en local : la logique de transformation (dédoublonnage avec watermark, jointure, fenêtres tumbling, glissante et session), la génération du graphe,
le script GraphX complet (Parquet inclus), l'analyse GraphFrames avec une doublure de l'API, la comparaison des degrés.
**Non testé** (paquets non téléchargeables dans l'environnement de préparation) : lecture Kafka, écriture Delta, S3A/MinIO avec le streaming, vrai jar GraphFrames.
Le premier lancement peut donc révéler une erreur ; envoyez-la en texte.
