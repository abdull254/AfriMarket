#!/usr/bin/env bash
# Change the live REVIEW / BLOCK cut-offs without retraining.
#
#   ./retraining/set_thresholds.sh              # show the current cut-offs
#   ./retraining/set_thresholds.sh 0.5          # REVIEW at 0.5, keep BLOCK
#   ./retraining/set_thresholds.sh 0.5 0.9      # REVIEW at 0.5, BLOCK at 0.9
#
# Lower REVIEW = more orders checked by analysts, more fraud caught.
# Higher REVIEW = fewer false alarms, more fraud missed.
# Restart the stream afterwards so it reads the new values:
#   docker compose restart spark-streaming
# Nightly retraining picks new cut-offs again; to keep yours, set REVIEW_AT
# (and BLOCK_AT) for retrain.sh, e.g. REVIEW_AT=0.5 ./retraining/retrain.sh
set -euo pipefail
REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
SPARK_CONTAINER="${SPARK_CONTAINER:-afrimarket-spark-master}"
MYSQL_CONTAINER="${MYSQL_CONTAINER:-afrimarket-mysql}"
HDFS="${HDFS_URI:-hdfs://hadoop:8020}"
WORK="/tmp/afrimarket-retrain"
TH="$HDFS/shared_data/member2_fraud_model_thresholds"
docker exec "$SPARK_CONTAINER" mkdir -p "$WORK"
docker cp "$REPO_DIR/retraining/model_log.py" "$SPARK_CONTAINER:$WORK/model_log.py" >/dev/null

docker exec -e TH="$TH" -e WORK="$WORK" -e NEW_REVIEW="${1:-}" -e NEW_BLOCK="${2:-}" \
  -e MYSQL_HOST="$MYSQL_CONTAINER" \
  -e MYSQL_USER="$(docker exec "$MYSQL_CONTAINER" printenv MYSQL_USER 2>/dev/null || true)" \
  -e MYSQL_PASSWORD="$(docker exec "$MYSQL_CONTAINER" printenv MYSQL_PASSWORD 2>/dev/null || true)" \
  "$SPARK_CONTAINER" python -c '
import os, sys
sys.path.insert(0, os.environ["WORK"])
from pyspark.sql import SparkSession
s = SparkSession.builder.appName("afrimarket-set-thresholds").config("spark.hadoop.dfs.replication", "1").getOrCreate()
s.sparkContext.setLogLevel("ERROR")
path = os.environ["TH"]
row = s.read.json(path).first()
review, block = float(row["review_at"]), float(row["block_at"])
print(f"Current: REVIEW at {review}, BLOCK at {block}")
if os.environ["NEW_REVIEW"]:
    review = float(os.environ["NEW_REVIEW"])
    block = float(os.environ["NEW_BLOCK"]) if os.environ["NEW_BLOCK"] else max(block, review)
    if not (0 < review <= block <= 1):
        raise SystemExit("Need 0 < REVIEW <= BLOCK <= 1")
    s.createDataFrame([(review, block)], ["review_at", "block_at"]).coalesce(1) \
        .write.mode("overwrite").json(path)
    import model_log
    model_log.record("thresholds", review, block, reason="cut-offs changed by hand")
    print(f"Saved:   REVIEW at {review}, BLOCK at {block}. Restart the stream to use them: docker compose restart spark-streaming")
s.stop()
'
