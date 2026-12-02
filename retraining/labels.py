"""
Where the retraining labels come from.

1. Analyst decisions (MySQL investigation_cases) are the strongest label we have:
   DECLINE = fraud (1), APPROVE = legitimate (0). They replace the dataset label
   for that transaction.
2. Customer complaints (Cassandra) go back to retraining only once they are
   reviewed and verified. Each fraud-type complaint opens an investigation case
   (if the transaction has none). When an analyst decides that case, the
   complaint is verified: DECLINE = confirmed fraud, APPROVE = not fraud, and
   that decision is the label (rule 1). Unreviewed complaints are never labels:
   in our data only about 26% of "Unauthorized Charge" and 15% of "Suspicious
   Seller" complaints are real fraud, so using them unreviewed would teach the
   model mostly wrong answers.

Everything here runs on the Spark driver (small tables), so retraining keeps
working if MySQL or the complaint export is unavailable: it just uses the
dataset labels, and says so.
"""
import csv
import os

from pyspark.sql import functions as F

FRAUD_COMPLAINTS = {"Unauthorized Charge", "Suspicious Seller"}
DECISION_LABEL = {"DECLINE": 1, "APPROVE": 0}


def _mysql():
    import pymysql
    return pymysql.connect(
        host=os.getenv("MYSQL_HOST", "afrimarket-mysql"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.environ["MYSQL_USER"], password=os.environ["MYSQL_PASSWORD"],
        database=os.getenv("MYSQL_DATABASE", "fraud"), connect_timeout=10, autocommit=True)


def read_analyst_decisions(since=None):
    """Returns ({TransactionID: label}, decided_since) from decided investigation cases.
    decided_since counts decisions made after `since` (a 'YYYY-MM-DD HH:MM:SS' UTC string)."""
    try:
        conn = _mysql()
    except Exception as e:
        print(f"Warning: could not read analyst decisions from MySQL ({e}); using dataset labels only.")
        return {}, 0
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT TransactionID, analyst_decision, updated_at FROM investigation_cases "
                        "WHERE analyst_decision IN ('APPROVE', 'DECLINE')")
            rows = cur.fetchall()
    finally:
        conn.close()
    labels = {int(tid): DECISION_LABEL[d] for tid, d, _ in rows}
    recent = sum(1 for _, _, t in rows if since is None or (t is not None and str(t) > since))
    return labels, recent


def read_complaints(path):
    """Fraud-type complaints from the export retrain.sh makes (transaction_id,category per line)."""
    if not path or not os.path.exists(path):
        return {}
    out = {}
    with open(path, newline="") as f:
        for row in csv.reader(f):
            if len(row) >= 2 and row[0].strip().isdigit() and row[1].strip() in FRAUD_COMPLAINTS:
                out[int(row[0])] = row[1].strip()
    return out


def queue_complaints_for_review(complaints, decided):
    """Opens an investigation case for each fraud-type complaint whose transaction was
    scored and has no case yet. Returns how many cases were opened."""
    todo = {tid: cat for tid, cat in complaints.items() if tid not in decided}
    if not todo:
        return 0
    try:
        conn = _mysql()
    except Exception as e:
        print(f"Warning: could not open cases for complaints ({e}).")
        return 0
    opened = 0
    try:
        with conn.cursor() as cur:
            for tid, cat in todo.items():
                opened += cur.execute(
                    "INSERT INTO investigation_cases (TransactionID, notes) "
                    "SELECT s.TransactionID, %s FROM scores s "
                    "WHERE s.TransactionID = %s AND NOT EXISTS "
                    "(SELECT 1 FROM investigation_cases c WHERE c.TransactionID = %s)",
                    (f"Opened from a customer complaint: {cat}", tid, tid))
    finally:
        conn.close()
    return opened


def complaint_review_counts(complaints, decisions):
    """How many fraud-type complaints were verified as fraud, verified as not fraud,
    or are still waiting for an analyst (and so are not used)."""
    fraud = sum(1 for t in complaints if decisions.get(t) == 1)
    legit = sum(1 for t in complaints if decisions.get(t) == 0)
    return fraud, legit, len(complaints) - fraud - legit


def apply_analyst_labels(spark, data, labels, label_col="isFraud"):
    """Replaces the label with the analyst's decision where there is one.
    Returns (data, changed): changed = rows whose label the analyst corrected."""
    if not labels:
        return data, 0
    dec = spark.createDataFrame([(k, v) for k, v in labels.items()],
                                "TransactionID long, analyst_label int")
    joined = data.join(F.broadcast(dec), "TransactionID", "left")
    changed = joined.filter(F.col("analyst_label").isNotNull() &
                            (F.col(label_col).isNull() |
                             (F.col(label_col) != F.col("analyst_label")))).count()
    out = joined.withColumn(label_col, F.coalesce(F.col("analyst_label"), F.col(label_col))) \
        .drop("analyst_label")
    return out, changed


def summary(stats):
    """One line for the retrain log and the dashboard."""
    return (f"analyst decisions {stats.get('analyst_fraud', 0)} fraud / "
            f"{stats.get('analyst_legit', 0)} legit ({stats.get('analyst_changed', 0)} labels corrected); "
            f"verified complaints {stats.get('complaints_fraud', 0)} fraud / "
            f"{stats.get('complaints_legit', 0)} not fraud, "
            f"{stats.get('complaints_pending', 0)} awaiting review (not used), "
            f"{stats.get('cases_opened', 0)} new cases opened")
