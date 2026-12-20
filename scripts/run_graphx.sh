#!/bin/sh
# Lance le code GraphX (Scala) avec spark-shell sur le cluster, depuis le conteneur Jupyter.
#   docker compose exec jupyter sh /workspace/scripts/run_graphx.sh
exec /opt/spark/bin/spark-shell \
  --master spark://spark-master:7077 \
  --conf spark.driver.host=jupyter \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.cores.max=2 \
  --conf spark.executor.memory=1g \
  --conf spark.sql.shuffle.partitions=4 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  -i /workspace/scripts/part6_graphx.scala
