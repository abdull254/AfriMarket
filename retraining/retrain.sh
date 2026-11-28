#!/usr/bin/env bash
# AfriMarket model retraining loop. Run it on the VM, from anywhere, while the
# Docker stack is up (Spark master and Hadoop running).
#
#   1. Build the training set: history + everything the stream archived since.
#   2. Train a candidate model with train_fraud_model.py (same code as the first model).
#   3. Compare the candidate with the live model on the newest data, and
#      promote it only if it is better. The old model is kept as a backup.
#
# Options:
#   --force     retrain even if few new transactions arrived since the last run
#   --dry-run   train and compare, but never replace the live model
#   --rollback  put the previous model back and stop
#
# After a promotion, restart the streaming job so it loads the new model.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
SPARK_CONTAINER="${SPARK_CONTAINER:-afrimarket-spark-master}"
HDFS="${HDFS_URI:-hdfs://hadoop-container:8020}"
MIN_NEW_ROWS="${MIN_NEW_ROWS:-500}"
STAMP="$(date +%Y%m%d-%H%M%S)"
RESULTS="/shared_data/retrain_results/${STAMP}"

FORCE=0; DRY_RUN=""; ROLLBACK=""
for arg in "$@"; do
  case "$arg" in
    --force) FORCE=1 ;;
    --dry-run) DRY_RUN="--dry-run" ;;
    --rollback) ROLLBACK="--rollback" ;;
    *) echo "Unknown option: $arg" >&2; exit 1 ;;
  esac
done
[ "$FORCE" = 1 ] && MIN_NEW_ROWS=0

submit() {
  docker exec "$SPARK_CONTAINER" spark-submit \
    --master spark://afrimarket-spark-master:7077 \
    --conf spark.hadoop.fs.defaultFS="$HDFS" \
    --py-files /shared_data/features.py "$@"
}

echo "== $(date) AfriMarket retrain =="
for f in features.py train_fraud_model.py retraining/prepare_retrain_data.py \
         retraining/compare_and_promote.py; do
  docker cp "$REPO_DIR/$f" "$SPARK_CONTAINER:/shared_data/$(basename "$f")"
done

if [ -n "$ROLLBACK" ]; then
  submit /shared_data/compare_and_promote.py --rollback
  exit 0
fi

echo "-- Step 1/3: build the training set"
set +e
submit /shared_data/prepare_retrain_data.py --min-new-rows "$MIN_NEW_ROWS"
rc=$?
set -e
if [ "$rc" = 3 ]; then
  echo "Not enough new transactions, keeping the live model. Done."
  exit 0
elif [ "$rc" != 0 ]; then
  echo "Building the training set failed (exit $rc)." >&2
  exit "$rc"
fi

echo "-- Step 2/3: train the candidate model"
submit /shared_data/train_fraud_model.py \
  --transactions "$HDFS/fraud/retrain/input_csv" \
  --model-dir /shared_data/member2_fraud_model_candidate \
  --results-dir "$RESULTS"

echo "-- Step 3/3: compare with the live model and promote if better"
submit /shared_data/compare_and_promote.py --results-dir "$RESULTS" $DRY_RUN

echo "Reports saved in $SPARK_CONTAINER:$RESULTS"
