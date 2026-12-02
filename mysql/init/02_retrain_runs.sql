USE fraud;

-- One row per retrain run (and per manual cut-off change or rollback).
-- Written by retraining/model_log.py, shown on the dashboard's Model & Retraining page.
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
);
