"""Exercise 25. Screen historical Olist orders for unusual purchase patterns.

Run from the project root:
docker compose -f docker-compose.spark.yml run --rm spark python machine_learning/detect_order_anomalies.py

Reads the complete Exercise 23 feature snapshot. Writes independent, versioned
outputs under data/machine_learning/anomaly_runs. No delivery labels are used.
"""
import json
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import joblib
import numpy as np
import pandas as pd
import sklearn
from sklearn.ensemble import IsolationForest

ML = Path(__file__).resolve().parents[1] / "data" / "machine_learning"
ID, TIME = "order_id", "order_purchase_timestamp"
INPUTS = ["total_product_value", "total_freight_value", "freight_ratio",
          "total_items", "unique_products", "unique_sellers"]
DISPLAY = ["total_order_value"]
LABELS = ["product value", "freight", "freight ratio", "item count",
          "product count", "seller count"]
# These are review budgets relative to the reference distribution.
BANDS = {"HIGH": 0.001, "MEDIUM": 0.005, "LOW": 0.01}


def save(path, data):
    path.write_text(json.dumps(data, indent=2, allow_nan=False), encoding="utf-8")


def load_orders(root):
    pointer = root / "latest_feature_run.json"
    if not pointer.is_file():
        raise FileNotFoundError(f"Run Exercise 23 first. Missing {pointer}")
    meta = json.loads(pointer.read_text(encoding="utf-8"))
    if meta.get("status") != "PASSED":
        raise ValueError("Exercise 23 feature run did not pass")
    run = meta["run_id"]
    folder = root / "runs" / run / "features"
    orders = pd.read_parquet(folder, columns=[ID, TIME] + INPUTS + DISPLAY)
    orders[TIME] = pd.to_datetime(orders[TIME], utc=True)
    if (orders[[ID,TIME]].isna().any().any() or orders[ID].duplicated().any()
            or orders[ID].astype(str).str.strip().eq("").any()):
        raise ValueError("Missing order ID, duplicate ID or missing purchase timestamp")
    for col in INPUTS + DISPLAY:
        orders[col] = pd.to_numeric(orders[col], errors="raise").astype(float)
    values = orders[INPUTS + DISPLAY].to_numpy()
    if not np.isfinite(values).all() or (values < 0).any():
        raise ValueError("Non-finite or negative values found. Check Exercise 23.")
    for col in INPUTS[3:]:
        if (orders[col] < 1).any() or (orders[col] % 1 != 0).any():
            raise ValueError(f"Invalid count in {col}")
    if ((orders.unique_products > orders.total_items).any()
            or (orders.unique_sellers > orders.total_items).any()
            or (orders.total_product_value <= 0).any()
            or not np.allclose(orders.total_order_value,
                               orders.total_product_value + orders.total_freight_value,
                               rtol=0, atol=0.005)):
        raise ValueError("Check order counts and financial reconciliation")
    if len(orders) < 5000:
        raise ValueError("This exercise requires at least 5,000 orders for the tail bands")
    return run, orders.sort_values([TIME,ID]).reset_index(drop=True)


def split(df):
    # Use timestamps as boundaries so a tie never crosses two datasets.
    a = df[TIME].iloc[int(0.60 * len(df))]
    b = df[TIME].iloc[int(0.80 * len(df))]
    sets = [df[df[TIME] < a], df[(df[TIME] >= a) & (df[TIME] < b)], df[df[TIME] >= b]]
    if min(map(len, sets)) < 1000:
        raise ValueError("Insufficient rows per period. Check timestamps.")
    return sets


def matrix(frame):
    # Compress long monetary and count tails. Apply the same transform at scoring.
    return np.log1p(frame[INPUTS].to_numpy(dtype=float))


def fit(train, reference):
    forest = IsolationForest(n_estimators=200, max_samples=512, contamination="auto",
                             random_state=42, n_jobs=2)
    forest.fit(matrix(train))
    # Negate score_samples so higher means more unusual.
    ref = np.sort(-forest.score_samples(matrix(reference)))
    if ref[0] == ref[-1]:
        raise ValueError("All reference scores are identical. Inspect input features.")
    return dict(forest=forest, features=INPUTS, transform="log1p", bands=BANDS,
                reference_scores=ref, sklearn_version=sklearn.__version__,
                training_p99=train[INPUTS].quantile(0.99).to_dict())


def classify(scores, bundle):
    ref = bundle["reference_scores"]
    # Fraction of reference orders at least as unusual. Count ties conservatively.
    tail = (len(ref) - np.searchsorted(ref, scores, side="left")) / len(ref)
    levels = np.select([tail <= limit for limit in bundle["bands"].values()],
                       list(bundle["bands"]), default="NORMAL")
    return tail, levels


def score(df, bundle):
    out = df.copy()
    scores = -bundle["forest"].score_samples(matrix(df))
    tail, levels = classify(scores, bundle)
    out["anomaly_score"] = scores
    out["reference_tail_pct"] = tail * 100
    out["severity"] = levels
    out["is_anomaly"] = levels != "NORMAL"
    # Context for human review, not a causal explanation of forest decisions.
    context = []
    for row in out.loc[out.is_anomaly, INPUTS].itertuples(index=False, name=None):
        high = [label for name, label, val in zip(INPUTS, LABELS, row)
                if val > bundle["training_p99"][name]]
        context.append("Above training p99: " + ", ".join(high) if high
                       else "Review combination of features")
    out["review_context"] = ""
    out.loc[out.is_anomaly, "review_context"] = context
    return out.sort_values(["anomaly_score", ID], ascending=[False, True])


def main(root=ML):
    feature_run, df = load_orders(root)
    train, reference, evaluation = split(df)
    print("Fit / reference / evaluation:", len(train), len(reference), len(evaluation), flush=True)
    run = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_") + uuid4().hex[:8]
    out = root / "anomaly_runs" / run
    out.mkdir(parents=True)
    bundle = fit(train, reference)
    bundle["feature_run_id"] = feature_run
    path = out / "isolation_forest.joblib"
    joblib.dump(bundle, path, compress=3)
    # Reload only the artifact just created locally.
    restored = joblib.load(path)
    np.testing.assert_allclose(bundle["forest"].score_samples(matrix(evaluation.iloc[:100])),
                               restored["forest"].score_samples(matrix(evaluation.iloc[:100])))
    scored = score(evaluation, restored)
    scored["anomaly_run_id"] = run
    flags = scored[scored.is_anomaly].copy()
    scored.to_parquet(out / "scored_orders.parquet", index=False)
    flags.to_parquet(out / "flagged_orders.parquet", index=False)
    flags.head(100).to_csv(out / "review_top_100.csv", index=False)
    monthly = scored.groupby(scored[TIME].dt.strftime("%Y-%m").rename("month")).agg(
        evaluated=(ID,"size"), flagged=("is_anomaly","sum"), average_score=("anomaly_score","mean"))
    monthly["flagged_pct"] = 100 * monthly.flagged / monthly.evaluated
    monthly.to_csv(out / "monthly_summary.csv")
    saved = pd.read_parquet(out / "scored_orders.parquet")
    saved_flags = pd.read_parquet(out / "flagged_orders.parquet")
    if (len(saved) != len(evaluation) or set(saved[ID]) != set(evaluation[ID])
            or not np.isfinite(saved.anomaly_score).all()
            or len(saved_flags) != len(flags)
            or set(saved_flags[ID]) != set(saved.loc[saved.is_anomaly, ID])
            or int(monthly.flagged.sum()) != len(flags)):
        raise ValueError("Output reconciliation failed")
    counts = {level: int((saved.severity == level).sum()) for level in [*BANDS, "NORMAL"]}
    if sum(counts.values()) != len(saved) or len(saved) - counts["NORMAL"] != len(flags):
        raise ValueError("Severity counts did not reconcile")
    periods = {label: dict(rows=len(part), first=part[TIME].min().isoformat(),
                           last=part[TIME].max().isoformat())
               for label, part in zip(["training","reference","evaluation"],
                                      [train,reference,evaluation])}
    report = dict(anomaly_run_id=run, feature_run_id=feature_run, input_orders=len(df),
                  scope="Delivered orders with known outcomes from Exercise 23. Historical review only.",
                  algorithm="Isolation Forest", sklearn_version=sklearn.__version__,
                  features=INPUTS, periods=periods, reference_tail_fractions=BANDS,
                  score_direction="Higher is more unusual. This is not a fraud probability.",
                  training_p99=bundle["training_p99"], severity_counts=counts,
                  flagged_orders=len(flags), flagged_pct=round(100*len(flags)/len(saved),4),
                  output_validation="PASSED", detection_accuracy="Unknown without reviewed labels")
    save(out / "anomaly_report.json", report)
    tmp = root / f".latest_anomaly_{run}.tmp"
    save(tmp, {"run_id":run, "feature_run_id":feature_run, "status":"PASSED"})
    tmp.replace(root / "latest_anomaly_run.json")
    print("Severity counts:", counts)
    print(f"Flagged {len(flags)} of {len(saved)} orders ({report['flagged_pct']}%)")
    print("Results:", out)
    print("ANOMALY OUTPUT VALIDATION PASSED")
    return out


if __name__ == "__main__":
    main()
