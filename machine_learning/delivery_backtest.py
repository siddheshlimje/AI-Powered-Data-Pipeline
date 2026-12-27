"""Exercise 24-B. Local, order-level Olist backtest using Exercise 23 Parquet.
Run in the project's Spark container with pandas, pyarrow and scikit-learn.
This experiment never overwrites the Exercise 24 model or its latest pointer.
"""
from pathlib import Path
import json
from datetime import datetime, timezone
from uuid import uuid4

import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import average_precision_score, roc_auc_score, precision_recall_curve

DATA = Path(__file__).resolve().parents[1] / "data"
ML = DATA / "machine_learning"
RAW = DATA / "raw" / "olist"
ID, TS, Y = "order_id", "order_purchase_timestamp", "is_late_delivery"
ACT = "order_delivered_customer_date"
BASE = """purchase_month purchase_day_of_week purchase_hour is_weekend
estimated_delivery_days total_items unique_products unique_sellers total_product_value
total_freight_value total_order_value average_item_price freight_ratio is_interstate
total_weight_g total_volume_cm3 missing_product_details missing_location""".split()


def read(name, columns):
    return pd.read_csv(RAW / f"olist_{name}_dataset.csv", usecols=columns.split())


def prior(rows, events, key, when, value=None, days=None):
    """Search each group's timestamp array. Events at the query instant are excluded."""
    result = np.zeros(len(rows))
    groups = events.sort_values(when).groupby(key, sort=False)
    for k, pos in rows.groupby(key, sort=False).indices.items():
        if k not in groups.indices:
            continue
        g = groups.get_group(k)
        dates = g[when].to_numpy(dtype="datetime64[ns]")
        query = rows.iloc[pos][TS].to_numpy(dtype="datetime64[ns]")
        hi = dates.searchsorted(query, side="left")
        lo = dates.searchsorted(query - np.timedelta64(days, "D")) if days else 0
        if value:
            sums = np.r_[0, g[value].to_numpy().cumsum()]
            result[pos] = sums[hi] - sums[lo]
        else:
            result[pos] = hi - lo
    return result


def features():
    meta = json.loads((ML / "latest_feature_run.json").read_text())
    if meta["status"] != "PASSED" or sorted(meta["feature_columns"]) != sorted(BASE):
        raise ValueError("Expected the 18 validated Exercise 23 features")
    folder = ML / "runs" / meta["run_id"]
    df = pd.read_parquet(folder / "features", columns=[ID, TS, Y] + BASE)
    if df[ID].duplicated().any() or df[ID].isna().any():
        raise ValueError("Expected one row per labeled order")
    df[TS] = pd.to_datetime(df[TS], utc=True).dt.tz_localize(None)
    df[BASE] = df[BASE].astype(float)
    orders = read("orders", f"{ID} customer_id {TS} {ACT} order_estimated_delivery_date")
    for col in (TS, ACT, "order_estimated_delivery_date"):
        orders[col] = pd.to_datetime(orders[col])
    customers = read("customers", "customer_id customer_zip_code_prefix customer_state")
    sellers = read("sellers", "seller_id seller_zip_code_prefix seller_state")
    items = read("order_items", "order_id seller_id").drop_duplicates()
    geo = read("geolocation", "geolocation_zip_code_prefix geolocation_lat geolocation_lng")
    geo = geo[geo.geolocation_lat.between(-34, 6) & geo.geolocation_lng.between(-74, -34)]
    centers = geo.groupby("geolocation_zip_code_prefix")[["geolocation_lat","geolocation_lng"]].median()
    # ZIP-prefix medians are static lookup data. Distances are straight-line approximations.
    for frame, prefix in [(customers, "customer"), (sellers, "seller")]:
        for axis in ("lat", "lng"):
            frame[prefix + axis] = np.radians(frame[prefix + "_zip_code_prefix"].map(
                centers["geolocation_" + axis]))
    edges = (items.merge(orders, on=ID, validate="m:1")
             .merge(customers, on="customer_id", how="left", validate="m:1")
             .merge(sellers, on="seller_id", how="left", validate="m:1"))
    # Workload uses every recorded purchase, including orders without delivery labels.
    rows = edges[edges[ID].isin(df[ID])].copy().reset_index(drop=True)
    if rows[[TS, ACT,"order_estimated_delivery_date"]].isna().any().any():
        raise ValueError("Missing dates for labeled orders")
    rows["volume30"] = prior(rows, edges, "seller_id", TS, days=30)
    rows["route"] = rows.seller_state.fillna("?") + ">" + rows.customer_state.fillna("?")
    rows["late"] = (rows[ACT].dt.normalize() > rows.order_estimated_delivery_date.dt.normalize()).astype(int)
    check = rows.drop_duplicates(ID).set_index(ID).reindex(df[ID])
    if not (check[TS].to_numpy() == df[TS].to_numpy()).all() or not (
            check.late.to_numpy() == df[Y].to_numpy()).all():
        raise ValueError("Exercise 23 dates or labels disagree with the raw orders")
    if not (rows.groupby(ID).size().reindex(df[ID]).to_numpy() == df.unique_sellers.to_numpy()).all():
        raise ValueError("Seller counts disagree with the raw order items")
    # Online history: use only outcomes already delivered strictly before this purchase.
    # One vote per order per seller or state route. Smooth sparse groups with a fixed prior.
    for key in ["seller_id", "route"]:
        events = rows.drop_duplicates([ID, key])
        n = prior(rows, events, key, ACT)
        late = prior(rows, events, key, ACT, "late")
        rows[key+"_history"] = n
        rows[key+"_late_rate"] = (late + 1) / (n + 20)
    a = (np.sin((rows.customerlat-rows.sellerlat)/2)**2 +
         np.cos(rows.customerlat)*np.cos(rows.sellerlat)*np.sin((rows.customerlng-rows.sellerlng)/2)**2)
    rows["km"] = 12742 * np.arcsin(np.sqrt(a.clip(0,1)))
    rows["geo_missing"] = rows.km.isna().astype(int)
    agg = rows.groupby(ID).agg(
        distance_max=("km","max"), distance_mean=("km","mean"), geo_missing=("geo_missing","max"),
        seller_late=("seller_id_late_rate","max"), route_late=("route_late_rate","max"),
        seller_history=("seller_id_history","min"), route_history=("route_history","min"),
        seller_volume30=("volume30","max"))
    agg[["distance_max","distance_mean"]] = agg[["distance_max","distance_mean"]].fillna(-1)
    df = df.join(agg, on=ID, validate="1:1")
    df[ACT] = check[ACT].to_numpy()
    angle = df.purchase_month * 2 * np.pi / 12
    df["month_sin"], df["month_cos"] = np.sin(angle), np.cos(angle)
    states = pd.get_dummies(rows[["customer_state","seller_state"]].fillna("unknown"), dtype=int)
    states = states.groupby(rows[ID]).max()
    df = df.join(states, on=ID, validate="1:1")
    enhanced = [c for c in BASE if c != "purchase_month"] + list(agg) + [
        "month_sin","month_cos"] + list(states)
    if not np.isfinite(df[enhanced + ["purchase_month"]].to_numpy(dtype=float)).all():
        raise ValueError("Non-finite features")
    return df.sort_values(TS).reset_index(drop=True), enhanced, meta["run_id"]


def metrics(y, scores, threshold):
    pred = scores >= threshold
    tp = int(np.sum(pred & (y == 1)))
    fp = int(pred.sum()) - tp
    fn = int(y.sum()) - tp
    return dict(threshold=float(threshold), alerts=int(pred.sum()), tp=tp, fp=fp, fn=fn,
                precision=tp/max(1,tp+fp), recall=tp/max(1,tp+fn),
                f1=2*tp/max(1,2*tp+fp+fn))


def choose(y, scores):
    p, r, t = precision_recall_curve(y, scores)
    f1 = 2*p[:-1]*r[:-1]/np.maximum(p[:-1]+r[:-1], 1e-12)
    return float(t[np.argmax(f1)])


def backtest(df, enhanced, out):
    # Three expanding windows. Keep the same fitted forest for validation and evaluation.
    # A 45-day gap reduces bias from deliveries still pending at a fold boundary.
    gap = pd.Timedelta(days=45)
    cuts = [df[TS].iloc[int(q*len(df))] for q in (.6,.7,.8)] + [df[TS].max() + pd.Timedelta(seconds=1)]
    reports = []
    for fold, (start,end) in enumerate(zip(cuts,cuts[1:]),1):
        fit_date = start - gap - pd.Timedelta(days=60)
        train = df[(df[TS] < fit_date-gap) & (df[ACT] < fit_date)]
        val = df[(df[TS] >= fit_date) & (df[TS] < start-gap) & (df[ACT] < start)]
        test = df[(df[TS] >= start) & (df[TS] < end)]
        if any(x[Y].nunique()!=2 for x in (train,val,test)):
            raise ValueError(f"Fold {fold} needs both labels in each split. Check date coverage.")
        print(f"Fold {fold}: {start} to {end}, train={len(train)}, validation={len(val)}, evaluation={len(test)}")
        output = test[[ID,TS,Y]].copy()
        for name, cols in [("original",BASE),("enhanced",enhanced)]:
            forest = RandomForestClassifier(n_estimators=100, max_depth=8, min_samples_leaf=10,
                    class_weight="balanced", random_state=42, n_jobs=2)
            forest.fit(train[cols], train[Y])
            threshold = choose(val[Y].to_numpy(), forest.predict_proba(val[cols])[:,1])
            scores = forest.predict_proba(test[cols])[:,1]
            y = test[Y].to_numpy()
            row = dict(fold=fold, model=name, start=str(start), end_exclusive=str(end),
                       train=len(train), validation=len(val), evaluation=len(test),
                       training_late_rate=float(train[Y].mean()), validation_late_rate=float(val[Y].mean()),
                       evaluation_late_rate=float(y.mean()), roc_auc=float(roc_auc_score(y,scores)),
                       average_precision=float(average_precision_score(y,scores)),
                       default=metrics(y,scores,.5), tuned=metrics(y,scores,threshold))
            reports.append(row)
            output[name+"_score"] = scores
            output[name+"_alert"] = scores >= threshold
            print(name, "AP",round(row["average_precision"],4),"ROC-AUC",round(row["roc_auc"],4),
                  "tuned",row["tuned"],flush=True)
        output.to_parquet(out/f"fold_{fold}.parquet",index=False)
    return reports


def main():
    df, enhanced, run = features()
    out = ML/"backtests"/(datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_")+uuid4().hex[:6])
    out.mkdir(parents=True)
    drift = df.groupby(df[TS].dt.strftime("%Y-%m")).agg(
        orders=(ID,"size"),late_rate=(Y,"mean"),mean_promised_days=("estimated_delivery_days","mean"),
        interstate_share=("is_interstate","mean"),missing_geo_share=("geo_missing","mean"))
    drift.to_csv(out/"monthly_drift.csv")
    results = backtest(df,enhanced,out)
    summary = {}
    for name in ["original","enhanced"]:
        rows = [r for r in results if r["model"]==name]
        summary[name] = {key:float(np.mean([r[key] for r in rows]))
                         for key in ["average_precision","roc_auc","evaluation_late_rate"]}
        for key in ["tp","fp","fn","alerts"]:
            summary[name][key] = sum(r["tuned"][key] for r in rows)
    report = dict(feature_run=run, enhanced_features=enhanced, folds=results, summary=summary,
                  scope="Exploratory rolling backtest on delivered orders. No deployment or new holdout.")
    (out/"report.json").write_text(json.dumps(report,indent=2,allow_nan=False))
    print(json.dumps(summary,indent=2))
    print("Backtest complete:",out)


if __name__ == "__main__":
    main()
