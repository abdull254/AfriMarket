#!/usr/bin/env bash
# AfriMarket model retraining loop. Run it on the VM, from anywhere, while the
# Docker stack is up (Spark master and Hadoop running).
#
#   1. Build the training set: history + everything the stream archived since.
#      Analyst decisions replace the dataset label (DECLINE = fraud, APPROVE = legit),
#      and fraud-type complaints open a case for analysts (see retraining/labels.py).
#   2. Train a candidate model with train_fraud_model.py (same code as the first model).
#   3. Compare the candidate with the live model on the newest data, and
#      promote it only if it is better. The old model is kept as a backup.
#
# Options:
#   --force     retrain even if few new transactions arrived since the last run
#   --dry-run   train and compare, but never replace the live model
#   --rollback  put the previous model back and stop
#   --nightly   for the scheduled run: first wait until live traffic is low
#               (see retraining/install_nightly.sh), and skip tonight if it stays high
#
# REVIEW_AT=0.5 (and BLOCK_AT=0.9) fix the cut-offs instead of letting training pick them.
#
# After a promotion, restart the stream so it loads the new model:
#   docker compose restart spark-streaming
set -Eeuo pipefail

REPO_DIR="$(cd "$(dirname "$0")/.." && pwd)"
SPARK_CONTAINER="${SPARK_CONTAINER:-afrimarket-spark-master}"
HDFS="${HDFS_URI:-hdfs://hadoop:8020}"
HADOOP_CONTAINER="${HADOOP_CONTAINER:-hadoop}"
# /shared_data is read-only in the Spark containers, so the job files go here.
WORK="/tmp/afrimarket-retrain"
MIN_NEW_ROWS="${MIN_NEW_ROWS:-500}"
STAMP="$(date +%Y%m%d-%H%M%S)"
RESULTS="$WORK/results/${STAMP}"

# Traffic check for --nightly: "busy" means more than MAX_TXN_PER_MIN transactions
# a minute were scored over the last TRAFFIC_WINDOW_MIN minutes (from MySQL).
MAX_TXN_PER_MIN="${MAX_TXN_PER_MIN:-20}"
TRAFFIC_WINDOW_MIN="${TRAFFIC_WINDOW_MIN:-15}"
WAIT_STEP_MIN="${WAIT_STEP_MIN:-15}"
MAX_WAIT_MIN="${MAX_WAIT_MIN:-180}"
MYSQL_CONTAINER="${MYSQL_CONTAINER:-afrimarket-mysql}"
CASSANDRA_CONTAINER="${CASSANDRA_CONTAINER:-afrimarket-cassandra}"

FORCE=0; DRY_RUN=""; ROLLBACK=""; NIGHTLY=0
for arg in "$@"; do
  case "$arg" in
    --force) FORCE=1 ;;
    --dry-run) DRY_RUN="--dry-run" ;;
    --rollback) ROLLBACK="--rollback" ;;
    --nightly) NIGHTLY=1 ;;
    *) echo "Unknown option: $arg" >&2; exit 1 ;;
  esac
done
[ "$FORCE" = 1 ] && MIN_NEW_ROWS=0

# The retrain log goes to MySQL for the dashboard; reuse the MySQL container's login.
MYSQL_USER_VAL="$(docker exec "$MYSQL_CONTAINER" printenv MYSQL_USER 2>/dev/null || true)"
MYSQL_PASSWORD_VAL="$(docker exec "$MYSQL_CONTAINER" printenv MYSQL_PASSWORD 2>/dev/null || true)"

submit() {
  docker exec -e HDFS_URI="$HDFS" -e MYSQL_HOST="$MYSQL_CONTAINER" \
    -e MYSQL_USER="$MYSQL_USER_VAL" -e MYSQL_PASSWORD="$MYSQL_PASSWORD_VAL" \
    "$SPARK_CONTAINER" spark-submit \
    --master spark://afrimarket-spark-master:7077 \
    --conf spark.hadoop.fs.defaultFS="$HDFS" \
    --conf spark.hadoop.dfs.replication=1 \
    --py-files "$WORK/features.py" "$@"
}

echo "== $(date) AfriMarket retrain =="

docker exec "$SPARK_CONTAINER" mkdir -p "$WORK"
for f in features.py train_fraud_model.py retraining/prepare_retrain_data.py \
         retraining/compare_and_promote.py retraining/model_log.py retraining/labels.py; do
  docker cp "$REPO_DIR/$f" "$SPARK_CONTAINER:$WORK/$(basename "$f")"
done

# Record skipped or failed runs too, so the dashboard shows them.
log_event() {
  docker exec -e MYSQL_HOST="$MYSQL_CONTAINER" \
    -e MYSQL_USER="$MYSQL_USER_VAL" -e MYSQL_PASSWORD="$MYSQL_PASSWORD_VAL" \
    -e EVENT="$1" -e REASON="$2" -e WORK="$WORK" "$SPARK_CONTAINER" \
    python -c 'import os, sys; sys.path.insert(0, os.environ["WORK"]); import model_log; model_log.record(os.environ["EVENT"], reason=os.environ["REASON"])' \
    || true
}
trap 'log_event failed "retrain.sh stopped with an error (see its output or retraining/nightly.log)"' ERR

recent_traffic() {
  docker exec "$MYSQL_CONTAINER" sh -c 'mysql -N -s -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" -D fraud \
    -e "SELECT COUNT(*) FROM scores WHERE stored_at >= NOW() - INTERVAL '"$TRAFFIC_WINDOW_MIN"' MINUTE"' 2>/dev/null
}

if [ "$NIGHTLY" = 1 ]; then
  waited=0
  limit=$((MAX_TXN_PER_MIN * TRAFFIC_WINDOW_MIN))
  while true; do
    n="$(recent_traffic || true)"
    if ! [[ "$n" =~ ^[0-9]+$ ]]; then
      echo "Could not read traffic from MySQL, retraining anyway."
      break
    fi
    echo "Traffic: $n transactions scored in the last $TRAFFIC_WINDOW_MIN min (quiet if at most $limit)."
    [ "$n" -le "$limit" ] && break
    if [ "$waited" -ge "$MAX_WAIT_MIN" ]; then
      echo "Traffic stayed high for $MAX_WAIT_MIN min. Skipping tonight, keeping the live model."
      log_event skipped "traffic stayed high for $MAX_WAIT_MIN min"
      exit 0
    fi
    echo "Still busy, checking again in $WAIT_STEP_MIN min."
    sleep $((WAIT_STEP_MIN * 60))
    waited=$((waited + WAIT_STEP_MIN))
  done
fi

if [ -n "$ROLLBACK" ]; then
  submit "$WORK/compare_and_promote.py" --rollback
  exit 0
fi

hdfs_has() { docker exec "$HADOOP_CONTAINER" hdfs dfs -test -e "$1" 2>/dev/null; }

if ! hdfs_has /fraud/processed/member2_transaction_history; then
  echo "The transaction history is not in HDFS yet (/fraud/processed/member2_transaction_history)." >&2
  echo "Load it and train the first model first (see README_Bintou.md)." >&2
  exit 1
fi
if ! hdfs_has /shared_data/member2_fraud_model; then
  echo "Note: there is no live model yet (/shared_data/member2_fraud_model)."
  echo "      This run's model will become the live model. To compare against a first model,"
  echo "      train it first (see README_Bintou.md)."
fi
if ! hdfs_has /fraud/stream/member2_raw_history; then
  echo "Note: the streaming job has not archived any transactions yet, so the new model"
  echo "      would only see the same history. Run the stream (spark-streaming) and the producer first."
fi

# Complaints live in Cassandra; export transaction_id,category for the labelling step.
# If Cassandra is down, retraining carries on without them.
complaints_tmp="$(mktemp)"
docker exec "$CASSANDRA_CONTAINER" cqlsh -e \
  "PAGING OFF; SELECT transaction_id, complaint_category FROM afrimarket.complaints_by_id;" 2>/dev/null \
  | awk -F'|' '/^ *[0-9]+ *\|/ { gsub(/^ +| +$/, "", $1); gsub(/^ +| +$/, "", $2); print $1 "," $2 }' \
  > "$complaints_tmp" || true
echo "Complaints exported from Cassandra: $(wc -l < "$complaints_tmp")"
docker cp "$complaints_tmp" "$SPARK_CONTAINER:$WORK/complaints.csv"
rm -f "$complaints_tmp"

echo "-- Step 1/3: build the training set"
docker exec "$SPARK_CONTAINER" rm -f "$WORK/label_stats.json"
rc=0
submit "$WORK/prepare_retrain_data.py" --min-new-rows "$MIN_NEW_ROWS" \
  --complaints "$WORK/complaints.csv" --stats "$WORK/label_stats.json" || rc=$?
if [ "$rc" = 3 ]; then
  echo "Not enough new transactions, keeping the live model. Done."
  log_event skipped "fewer than $MIN_NEW_ROWS new transactions since the last retrain"
  exit 0
elif [ "$rc" != 0 ]; then
  echo "Building the training set failed (exit $rc)." >&2
  log_event failed "building the training set failed (exit $rc)"
  exit "$rc"
fi

echo "-- Step 2/3: train the candidate model"
submit "$WORK/train_fraud_model.py" \
  --transactions "$HDFS/fraud/retrain/input_csv" \
  --model-dir /shared_data/member2_fraud_model_candidate \
  --results-dir "$RESULTS" \
  ${REVIEW_AT:+--review-at "$REVIEW_AT"} ${BLOCK_AT:+--block-at "$BLOCK_AT"}

echo "-- Step 3/3: compare with the live model and promote if better"
submit "$WORK/compare_and_promote.py" --results-dir "$RESULTS" \
  --label-stats "$WORK/label_stats.json" $DRY_RUN

echo "Reports saved in $SPARK_CONTAINER:$RESULTS"
