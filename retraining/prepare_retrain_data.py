"""
Retraining step 1: build the training set for the next model.

Combines the historical transactions with every transaction the streaming job
has archived since (stream_transactions.py writes them to
/fraud/stream/member2_raw_history), drops duplicates, and writes one CSV that
train_fraud_model.py can read.

Exit codes: 0 = data written, 3 = not enough new transactions since the last
retrain, so there is nothing to do (retrain.sh then stops without training).

Usage (inside the Spark container):
  spark-submit --conf spark.hadoop.fs.defaultFS=hdfs://hadoop-container:8020 \
      /shared_data/prepare_retrain_data.py [--min-new-rows 500]
"""
import argparse
import sys

from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://hadoop-container:8020"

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
                help="skip retraining unless at least this many rows are new since the last retrain")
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
# Only transactions with a known outcome can teach the model anything.
data = data.filter(F.col("isFraud").isNotNull()).dropDuplicates(["TransactionID"]).cache()
total = data.count()
fraud = data.filter(F.col("isFraud") == 1).count()

last_rows = 0
if exists(args.log):
    last = spark.read.json(args.log).orderBy(F.col("run_at").desc()).first()
    last_rows = int(last["rows_total"]) if last and last["rows_total"] is not None else 0
new_rows = total - last_rows

print(f"History rows: {history.count():,} | archived by the stream: {n_stream:,} | "
      f"unique labelled rows: {total:,} (fraud {fraud / max(total, 1):.2%})")
print(f"Rows used by the last retrain: {last_rows:,} | new since then: {new_rows:,}")

if new_rows < args.min_new_rows:
    print(f"Fewer than {args.min_new_rows} new rows, skipping this retrain. "
          f"Use --force in retrain.sh to train anyway.")
    spark.stop()
    sys.exit(3)

data.orderBy("TransactionDT").coalesce(1).write.mode("overwrite") \
    .option("header", True).csv(args.output)
print(f"Wrote {total:,} rows to {args.output}")
spark.stop()
