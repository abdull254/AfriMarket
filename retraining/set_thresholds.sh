#!/usr/bin/env bash
# Change the live REVIEW / BLOCK cut-offs without retraining.
#
#   ./retraining/set_thresholds.sh              # show the current cut-offs
#   ./retraining/set_thresholds.sh 0.5          # REVIEW at 0.5, keep BLOCK
#   ./retraining/set_thresholds.sh 0.5 0.9      # REVIEW at 0.5, BLOCK at 0.9
#
# Lower REVIEW = more orders checked by analysts, more fraud caught.
# Higher REVIEW = fewer false alarms, more fraud missed.
# Restart the streaming job afterwards so it reads the new values.
# Nightly retraining picks new cut-offs again; to keep yours, set REVIEW_AT
# (and BLOCK_AT) for retrain.sh, e.g. REVIEW_AT=0.5 ./retraining/retrain.sh
set -euo pipefail
REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
SPARK_CONTAINER="${SPARK_CONTAINER:-afrimarket-spark-master}"
docker cp "$REPO_DIR/retraining/model_log.py" "$SPARK_CONTAINER:/shared_data/model_log.py" >/dev/null
TH="hdfs://hadoop-container:8020/shared_data/member2_fraud_model_thresholds"

docker exec -e TH="$TH" -e NEW_REVIEW="${1:-}" -e NEW_BLOCK="${2:-}" "$SPARK_CONTAINER" python -c '
import os, sys
sys.path.insert(0, "/shared_data")
from pyspark.sql import SparkSession
s = SparkSession.builder.appName("afrimarket-set-thresholds").getOrCreate()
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
    print(f"Saved:   REVIEW at {review}, BLOCK at {block}. Restart the streaming job to use them.")
s.stop()
'
