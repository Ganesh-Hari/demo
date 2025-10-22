#!/usr/bin/env bash
set -e


# Wait a bit so master comes alive
sleep 5


MASTER_URL=${SPARK_MASTER_URL:-spark://spark-master:7077}


# Run spark-submit
/opt/bitnami/spark/bin/spark-submit \
--master ${MASTER_URL} \
--deploy-mode client \
/opt/app/trending.py \
--input /opt/resources/dataset1.json \
--output /opt/output/top_trending_per_day.json \
--window 3


# Keep container alive for debugging (or exit to finish)
sleep 2