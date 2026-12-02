"""
Retraining step 3: compare the new (candidate) model with the live one and
promote the candidate only if it is better.

Both models are scored on the same newest slice of the data: the candidate's
own test set from train_fraud_model.py (same time split, same fractions). The
candidate never trained on it, and neither did the live model, which was
trained on older rows. The winner is picked on AUC-PR, the metric used for
model selection in train_fraud_model.py.

On promotion the live model and thresholds are first copied to
<live>_previous, then replaced by the candidate. `--rollback` puts the
previous model back. Every run (promoted or not) is appended to the retrain
log in HDFS.

Usage (inside the Spark container):
  spark-submit --py-files features.py compare_and_promote.py [--min-gain 0.0] [--dry-run] [--rollback]
  (retrain.sh runs it for you)
"""
import argparse
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession, functions as F
from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array

from features import LABEL, TIME, NUMERIC, CATEGORICAL, clean, add_uid, add_features
import model_log

HDFS = os.getenv("HDFS_URI", "hdfs://hadoop:8020")

ap = argparse.ArgumentParser()
ap.add_argument("--data", default=HDFS + "/fraud/retrain/input_csv")
ap.add_argument("--live-model", default=HDFS + "/shared_data/member2_fraud_model")
ap.add_argument("--candidate-model", default=HDFS + "/shared_data/member2_fraud_model_candidate")
ap.add_argument("--log", default=HDFS + "/fraud/retrain/log")
ap.add_argument("--results-dir", default=None, help="also write the comparison here (local folder)")
ap.add_argument("--val-fraction", type=float, default=0.15)
ap.add_argument("--test-fraction", type=float, default=0.15)
ap.add_argument("--fp-cost", type=float, default=15.0)
ap.add_argument("--min-gain", type=float, default=0.0,
                help="candidate must beat the live AUC-PR by more than this")
ap.add_argument("--dry-run", action="store_true", help="compare only, never promote")
ap.add_argument("--rollback", action="store_true", help="restore <live>_previous and exit")
ap.add_argument("--label-stats", default=None,
                help="label counts written by prepare_retrain_data.py (JSON)")
args = ap.parse_args()

spark = SparkSession.builder.appName("afrimarket-retrain-compare").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

live_th = args.live_model.rstrip("/") + "_thresholds"
cand_th = args.candidate_model.rstrip("/") + "_thresholds"
prev_model = args.live_model.rstrip("/") + "_previous"
prev_th = prev_model + "_thresholds"


def exists(path):
    p = spark._jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def read_thresholds(path):
    row = spark.read.json(path).first()
    return float(row["review_at"]), float(row["block_at"])


def write_thresholds(path, review_at, block_at):
    spark.createDataFrame([(review_at, block_at)], ["review_at", "block_at"]) \
        .coalesce(1).write.mode("overwrite").json(path)


def copy_model(src, src_th, dst, dst_th):
    # load() reads everything into memory, so overwriting dst is safe even if dst == a model
    # that a running stream has already loaded.
    model = PipelineModel.load(src)
    review_at, block_at = read_thresholds(src_th)
    model.write().overwrite().save(dst)
    write_thresholds(dst_th, review_at, block_at)


if args.rollback:
    if not exists(prev_model):
        sys.exit(f"No previous model at {prev_model}, nothing to roll back to.")
    copy_model(prev_model, prev_th, args.live_model, live_th)
    r_at, b_at = read_thresholds(live_th)
    model_log.record("rollback", r_at, b_at, reason="previous model restored by hand")
    print(f"Rolled back: {args.live_model} is now the previous model again. "
          f"Restart the stream to load it: docker compose restart spark-streaming")
    spark.stop()
    sys.exit(0)

# Same features and the same time split as train_fraud_model.py ------------------
df = spark.read.csv(args.data, header=True, inferSchema=True)
df = add_features(add_uid(clean(df)))
df = df.withColumn(LABEL, F.col(LABEL).cast("double"))
df = df.select("TransactionID", TIME, LABEL, *NUMERIC, *CATEGORICAL).cache()
rows_total = df.count()
cut_test = df.approxQuantile(TIME, [1 - args.test_fraction], 0.0001)[0]
test = df.filter(F.col(TIME) > cut_test).cache()

pr_eval = BinaryClassificationEvaluator(labelCol=LABEL, metricName="areaUnderPR")
roc_eval = BinaryClassificationEvaluator(labelCol=LABEL, metricName="areaUnderROC")


def evaluate(model_path, th_path):
    model = PipelineModel.load(model_path)
    review_at, block_at = read_thresholds(th_path)
    pred = model.transform(test).withColumn("risk_score", vector_to_array("probability")[1]).cache()
    hit = F.col("risk_score") >= review_at
    fraud = F.col(LABEL) == 1
    row = pred.agg(
        F.sum(F.when(fraud, F.col("TransactionAmt")).otherwise(0)).alias("total"),
        F.sum(F.when(hit & fraud, F.col("TransactionAmt")).otherwise(0)).alias("caught"),
        F.sum((hit & ~fraud).cast("int")).alias("fp")).first()
    total, caught, fp = row.total or 0.0, row.caught or 0.0, row.fp or 0
    return {
        "auc_pr": round(pr_eval.evaluate(pred), 4),
        "auc_roc": round(roc_eval.evaluate(pred), 4),
        "review_at": review_at, "block_at": block_at,
        "pct_fraud_dollars_caught": round(caught / total, 4) if total else 0.0,
        "false_positives": fp,
        "net_savings": round(caught - fp * args.fp_cost, 2),
    }


candidate = evaluate(args.candidate_model, cand_th)
live = evaluate(args.live_model, live_th) if exists(args.live_model) else None

if live is None:
    better, reason = True, "no live model yet"
elif candidate["auc_pr"] > live["auc_pr"] + args.min_gain:
    better, reason = True, (f"candidate AUC-PR {candidate['auc_pr']} beats live "
                            f"{live['auc_pr']} by more than {args.min_gain}")
else:
    better, reason = False, (f"candidate AUC-PR {candidate['auc_pr']} does not beat live "
                             f"{live['auc_pr']} by more than {args.min_gain}")
promote = better and not args.dry_run

n_test = test.count()
print("\n============ Retrain comparison ============")
print(f"Rows: {rows_total:,} | comparison slice (newest {args.test_fraction:.0%}): {n_test:,}")
print(f"{'model':<12}{'AUC-PR':>8}{'AUC-ROC':>9}{'REVIEW at':>11}{'$ caught':>10}{'FP':>6}{'net $':>11}")
for name, m in [("live", live), ("candidate", candidate)]:
    if m:
        print(f"{name:<12}{m['auc_pr']:>8}{m['auc_roc']:>9}{m['review_at']:>11}"
              f"{m['pct_fraud_dollars_caught']:>10.1%}{m['false_positives']:>6}{m['net_savings']:>11,.0f}")
print(f"Decision: {'PROMOTE' if promote else 'KEEP LIVE MODEL'} ({reason}"
      f"{', dry run' if args.dry_run and better else ''})")

if promote:
    if live is not None:
        copy_model(args.live_model, live_th, prev_model, prev_th)
        print(f"Backed up the live model to {prev_model}")
    copy_model(args.candidate_model, cand_th, args.live_model, live_th)
    print(f"Promoted the candidate to {args.live_model}. "
          f"Restart the stream to score with it: docker compose restart spark-streaming")

if promote:
    in_use = (candidate["review_at"], candidate["block_at"])
elif live is not None:
    in_use = (live["review_at"], live["block_at"])
else:
    in_use = (None, None)
label_stats = {}
if args.label_stats and os.path.exists(args.label_stats):
    with open(args.label_stats) as f:
        label_stats = json.load(f)
if label_stats:
    print("Labels: " + label_stats.get("note", ""))
model_log.record("retrain", *in_use, live=live, candidate=candidate, promoted=promote,
                 dry_run=args.dry_run, reason=reason, rows_total=rows_total, rows_compared=n_test,
                 label_note=label_stats.get("note"))

entry = {
    "run_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    "rows_total": rows_total, "rows_compared": n_test,
    "live": live, "candidate": candidate,
    "promoted": promote, "dry_run": args.dry_run, "reason": reason,
    "labels": label_stats or None,
}
# A dry run is not a retrain, so it does not reset the "new rows" counter.
if not args.dry_run:
    spark.createDataFrame([(json.dumps(entry),)], ["value"]).select(
        F.from_json("value", "run_at string, rows_total long, promoted boolean, reason string")
        .alias("j"), "value").select("j.*", F.col("value").alias("details")) \
        .coalesce(1).write.mode("append").json(args.log)
if args.results_dir:
    os.makedirs(args.results_dir, exist_ok=True)
    with open(os.path.join(args.results_dir, "retrain_comparison.json"), "w") as f:
        json.dump(entry, f, indent=2)
spark.stop()
