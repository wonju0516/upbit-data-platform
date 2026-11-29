#!/bin/bash
# HDFS 기본 폴더. 이미 있으면 그대로 둔다. Spark는 uid 185(spark)로 쓴다.
set -e
hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /lake/delta /lake/checkpoints /tmp
hdfs dfs -chown -R spark:spark /lake
hdfs dfs -chmod 1777 /tmp
hdfs dfs -ls /
