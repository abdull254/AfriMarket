"""
Retraining step 1: build the training set for the next model.

Combines the historical transactions with every transaction the streaming job
has archived since (stream_transactions.py writes them to
/fraud/stream/member2_raw_history), drops duplicates, and writes one CSV that
train_fraud_model.py can read.

Labels: analyst decisions on investigation cases replace the dataset label
(DECLINE = fraud, APPROVE = legitimate). Fraud-type customer complaints open an
investigation case and feed retraining only once an analyst has reviewed and
verified them; unreviewed complaints are never used. See labels.py.

Exit codes: 0 = data written, 3 = not enough new transactions since the last
retrain, so there is nothing to do (retrain.sh then stops without training).

Usage (inside the Spark container):
  HDFS_URI=hdfs://hadoop:8020 spark-submit prepare_retrain_data.py [--min-new-rows 500]
  (retrain.sh runs it for you)
"""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession, functions as F

import labels as L

HDFS = os.getenv("HDFS_URI", "hdfs://hadoop:8020")

# The columns the streaming job archives (same list as stream_transactions.py).
# The history has more columns; the model only needs these.
COLUMNS = [
    "TransactionID", "TransactionDT", "TransactionAmt",
    "card1", "card2", "card3", "card5", "addr1", "dist1",
    "C1", "C2", "C5", "C6", "C9", "C11", "C13", "C14",
    "D1", "D4", "D10", "D15", "ProductCD", "card4", "card6",
    "P_emaildomain", "R_emaildomain", "DeviceType", "isFraud"
]

ap = argparse.ArgumentParser()
ap.add_argument("--history", default=HDFS + "/fraud/processed/member2_transaction_history")
ap.add_argument("--stream-archive", default=HDFS + "/fraud/stream/member2_raw_history")
ap.add_argument("--output", default=HDFS + "/fraud/retrain/input_csv")
ap.add_argument("--log", default=HDFS + "/fraud/retrain/log",
                help="retrain log written by compare_and_promote.py")
ap.add_argument("--min-new-rows", type=int, default=500,
                help="skip retraining unless at least this many rows (or analyst decisions) are new "
                     "since the last retrain")
ap.add_argument("--complaints", default=None,
                help="local CSV of transaction_id,category exported from Cassandra by retrain.sh")
ap.add_argument("--stats", default=None, help="write label counts here (JSON) for the retrain log")
args = ap.parse_args()

spark = SparkSession.builder.appName("afrimarket-retrain-prepare").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def exists(path):
    p = spark._jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


history = spark.read.parquet(args.history).select(*COLUMNS)
parts = [history]
n_stream = 0
if exists(args.stream_archive):
    # Partition folders (batch_id=N) add a batch_id column; keep only the event columns.
    stream = spark.read.parquet(args.stream_archive).select(*COLUMNS)
    n_stream = stream.count()
    parts.append(stream)

data = parts[0]
for p in parts[1:]:
    data = data.unionByName(p)
data = data.dropDuplicates(["TransactionID"])

last_rows, last_run = 0, None
if exists(args.log):
    last = spark.read.json(args.log).orderBy(F.col("run_at").desc()).first()
    last_rows = int(last["rows_total"]) if last and last["rows_total"] is not None else 0
    if last and last["run_at"]:
        last_run = last["run_at"][:19].replace("T", " ")

# Analyst decisions replace the dataset label; fraud-type complaints go to analysts.
decisions, new_decisions = L.read_analyst_decisions(since=last_run)
complaints = L.read_complaints(args.complaints)
cases_opened = L.queue_complaints_for_review(complaints, decisions)
data, changed = L.apply_analyst_labels(spark, data, decisions)

# Only transactions with a known outcome can teach the model anything.
data = data.filter(F.col("isFraud").isNotNull()).cache()
total = data.count()
fraud = data.filter(F.col("isFraud") == 1).count()
stats = {
    "analyst_fraud": sum(1 for v in decisions.values() if v == 1),
    "analyst_legit": sum(1 for v in decisions.values() if v == 0),
    "analyst_changed": changed, "analyst_new": new_decisions,
    "complaints": len(complaints), "cases_opened": cases_opened,
}
stats["complaints_fraud"], stats["complaints_legit"], stats["complaints_pending"] = \
    L.complaint_review_counts(complaints, decisions)
stats["note"] = L.summary(stats)
print("Labels: " + stats["note"])
if args.stats:
    with open(args.stats, "w") as f:
        json.dump(stats, f)

# New analyst decisions count as new information, like new transactions.
new_rows = total - last_rows + new_decisions

print(f"History rows: {history.count():,} | archived by the stream: {n_stream:,} | "
      f"unique labelled rows: {total:,} (fraud {fraud / max(total, 1):.2%})")
print(f"Rows used by the last retrain: {last_rows:,} | new since then: {total - last_rows:,} rows "
      f"+ {new_decisions:,} analyst decisions")

if new_rows < args.min_new_rows:
    print(f"Fewer than {args.min_new_rows} new rows and decisions, skipping this retrain. "
          f"Use --force in retrain.sh to train anyway.")
    spark.stop()
    sys.exit(3)

data.orderBy("TransactionDT").coalesce(1).write.mode("overwrite") \
    .option("header", True).csv(args.output)
print(f"Wrote {total:,} rows to {args.output}")
spark.stop()
