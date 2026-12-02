"""
Records retraining events in MySQL (table retrain_runs) for the dashboard's
Model & Retraining page. Logging never breaks retraining: if MySQL is not
reachable, it prints a warning and carries on.

event: "retrain" | "rollback" | "thresholds" | "skipped" | "failed"
label_note: where the labels came from (analyst decisions, complaints), see labels.py
review_at / block_at: the cut-offs the live model uses AFTER this event.
"""
import os

CREATE = """
CREATE TABLE IF NOT EXISTS retrain_runs (
    run_id BIGINT NOT NULL AUTO_INCREMENT,
    run_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    event VARCHAR(20) NOT NULL,
    promoted BOOLEAN NOT NULL DEFAULT FALSE,
    dry_run BOOLEAN NOT NULL DEFAULT FALSE,
    reason VARCHAR(255),
    rows_total BIGINT,
    rows_compared BIGINT,
    live_auc_pr DOUBLE, candidate_auc_pr DOUBLE,
    live_pct_caught DOUBLE, candidate_pct_caught DOUBLE,
    live_false_positives INT, candidate_false_positives INT,
    live_net_savings DOUBLE, candidate_net_savings DOUBLE,
    review_at DOUBLE,
    block_at DOUBLE,
    label_note VARCHAR(255),
    PRIMARY KEY (run_id)
)"""

# Tables created before label_note existed get the column on the next log.
ADD_LABEL_NOTE = "ALTER TABLE retrain_runs ADD COLUMN label_note VARCHAR(255)"

COLUMNS = ["event", "promoted", "dry_run", "reason", "rows_total", "rows_compared",
           "live_auc_pr", "candidate_auc_pr", "live_pct_caught", "candidate_pct_caught",
           "live_false_positives", "candidate_false_positives",
           "live_net_savings", "candidate_net_savings", "review_at", "block_at", "label_note"]


def record(event, review_at=None, block_at=None, live=None, candidate=None, **fields):
    row = dict(fields, event=event, review_at=review_at, block_at=block_at)
    for prefix, m in [("live", live), ("candidate", candidate)]:
        if m:
            row[f"{prefix}_auc_pr"] = m.get("auc_pr")
            row[f"{prefix}_pct_caught"] = m.get("pct_fraud_dollars_caught")
            row[f"{prefix}_false_positives"] = m.get("false_positives")
            row[f"{prefix}_net_savings"] = m.get("net_savings")
    for key in ("reason", "label_note"):
        if row.get(key):
            row[key] = str(row[key])[:255]
    try:
        import pymysql
        conn = pymysql.connect(
            host=os.getenv("MYSQL_HOST", "afrimarket-mysql"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            user=os.environ["MYSQL_USER"], password=os.environ["MYSQL_PASSWORD"],
            database=os.getenv("MYSQL_DATABASE", "fraud"), connect_timeout=10, autocommit=True)
        try:
            with conn.cursor() as cur:
                cur.execute(CREATE)
                cur.execute("SHOW COLUMNS FROM retrain_runs LIKE 'label_note'")
                if not cur.fetchone():
                    cur.execute(ADD_LABEL_NOTE)
                cur.execute(f"INSERT INTO retrain_runs ({', '.join(COLUMNS)}) "
                            f"VALUES ({', '.join(['%s'] * len(COLUMNS))})",
                            [row.get(c) for c in COLUMNS])
        finally:
            conn.close()
        print("Logged to MySQL retrain_runs for the dashboard.")
    except Exception as e:  # never fail a retrain because of the dashboard log
        print(f"Warning: could not log to MySQL ({e}); the dashboard will not show this run.")
