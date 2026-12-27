import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark_processing"))
from spark_utils import create_spark_session

ML = ROOT / "data" / "machine_learning"
TARGET = "is_late_delivery"
TIME = "order_purchase_timestamp"
FEATURES = """
purchase_month purchase_day_of_week purchase_hour is_weekend estimated_delivery_days
total_items unique_products unique_sellers total_product_value total_freight_value
total_order_value average_item_price freight_ratio is_interstate total_weight_g
total_volume_cm3 missing_product_details missing_location
""".split()
MODELS = ["Logistic Regression", "Random Forest", "Gradient Boosted Trees"]


def save(path, obj):
    path.write_text(json.dumps(obj, indent=2, allow_nan=False), encoding="utf-8")


def distribution(df):
    counts = {r[TARGET]: r["count"] for r in df.groupBy(TARGET).count().collect()}
    if set(counts) != {0, 1}:
        raise ValueError(f"Expected both classes 0 and 1. Found {counts}")
    return counts


def weighted(df):
    counts = distribution(df)
    n = sum(counts.values())
    return df.withColumn("class_weight", F.when(F.col(TARGET) == 1, n / (2 * counts[1]))
                         .otherwise(n / (2 * counts[0])))


def fit(name, data, cols):
    options = dict(labelCol=TARGET, featuresCol="features", weightCol="class_weight")
    if name == MODELS[0]:
        estimator = LogisticRegression(**options, maxIter=50, regParam=0.05, standardization=True)
    elif name == MODELS[1]:
        estimator = RandomForestClassifier(**options, numTrees=50, maxDepth=8,
                                           minInstancesPerNode=10, seed=42)
    else:
        estimator = GBTClassifier(**options, maxIter=30, maxDepth=5, stepSize=0.1,
                                  minInstancesPerNode=10, seed=42)
    assembler = VectorAssembler(inputCols=cols, outputCol="features", handleInvalid="error")
    return Pipeline(stages=[assembler, estimator]).fit(data)


def predict(model, df):
    return (model.transform(df)
            .withColumn("risk_score", vector_to_array("probability")[1])
            .withColumn("predicted_late", (F.col("risk_score") >= 0.5).cast("int"))
            .withColumn("risk_category", F.when(F.col("risk_score") >= 0.70, "HIGH")
                        .when(F.col("risk_score") >= 0.40, "MEDIUM").otherwise("LOW"))
            .select("order_id", TIME, "total_items", "total_order_value",
                    "estimated_delivery_days", "is_interstate", TARGET,
                    "predicted_late", "risk_score", "risk_category"))


def confusion_metrics(tp, tn, fp, fn):
    n = tp + tn + fp + fn
    if not (tp + fn and tn + fp):
        raise ValueError("Both outcome classes are required for evaluation")
    recall = tp / (tp + fn)
    specificity = tn / (tn + fp)
    return dict(total_predictions=n, true_positive=tp, true_negative=tn,
                false_positive=fp, false_negative=fn, accuracy=(tp + tn) / n,
                precision=tp / (tp + fp) if tp + fp else 0.0, recall=recall,
                f1_score=2 * tp / (2 * tp + fp + fn), specificity=specificity,
                balanced_accuracy=(recall + specificity) / 2,
                positive_class_rate=(tp + fn) / n, always_on_time_accuracy=(tn + fp) / n)


def evaluate(pred):
    score = F.col("risk_score")
    if pred.filter(score.isNull() | F.isnan(score) | ~score.between(0, 1)).take(1):
        raise ValueError("Invalid risk score")
    counts = {(r[TARGET], r.predicted_late): r["count"]
              for r in pred.groupBy(TARGET, "predicted_late").count().collect()}
    metrics = confusion_metrics(*(counts.get(key, 0) for key in [(1,1), (0,0), (0,1), (1,0)]))
    for key, metric in [("pr_auc", "areaUnderPR"), ("roc_auc", "areaUnderROC")]:
        metrics[key] = BinaryClassificationEvaluator(
            labelCol=TARGET, rawPredictionCol="risk_score", metricName=metric).evaluate(pred)
    print(json.dumps(metrics, indent=2), flush=True)
    return metrics


def run(spark, out):
    start = perf_counter()
    pointer = ML / "latest_feature_run.json"
    if not pointer.is_file():
        raise FileNotFoundError("Run Exercise 23 first. Missing " + str(pointer))
    meta = json.loads(pointer.read_text(encoding="utf-8"))
    cols = meta["feature_columns"]
    if (meta["status"] != "PASSED" or meta["target_column"] != TARGET
            or sorted(cols) != sorted(FEATURES)):
        raise ValueError("Expected the 18 validated features from Exercise 23")
    folder = ML / "runs" / meta["run_id"]
    quality = ROOT / "data" / "quality" / "validated" / meta["quality_run_id"]
    train, test = [spark.read.parquet(str(folder / part)).cache() for part in ("train", "test")]
    sizes = []
    for part, data in [("train", train), ("test", test)]:
        summary = data.agg(F.count("*"), F.countDistinct("order_id"), F.count(TIME)).first()
        if not summary[0] or len(set(summary)) != 1:
            raise ValueError(f"Empty {part}, duplicate orders or missing IDs/timestamps")
        sizes.append(summary[0])
    print("Training and test rows:", sizes)
    if train.join(test, "order_id", "inner").take(1):
        raise ValueError("Train and test sets overlap")
    if train.agg(F.max(TIME)).first()[0] >= test.agg(F.min(TIME)).first()[0]:
        raise ValueError("Train and test sets are out of chronological order")

    # Actual delivery is used only to check if a label was known at the cutoff.
    outcomes = (spark.read.parquet(str(quality)).groupBy("order_id")
                .agg(F.max(F.to_timestamp("order_delivered_customer_date")).alias("_actual")))
    history = (train.join(outcomes, "order_id", "left")
               .withColumn("_epoch", F.col(TIME).cast("long")).cache())
    if history.filter(F.col("_actual").isNull()).take(1):
        raise ValueError("Training orders have missing delivery dates")
    cutoff = int(history.approxQuantile("_epoch", [0.8], 0.001)[0])
    dev = history.filter((F.col("_epoch") < cutoff) &
                         (F.col("_actual").cast("long") < cutoff)).select(*train.columns).cache()
    valid = history.filter(F.col("_epoch") >= cutoff).select(*train.columns).cache()
    nd, nv = dev.count(), valid.count()
    print("Development and validation rows:", nd, nv)
    history.unpersist()
    distribution(valid)
    training = weighted(dev)
    comparison = {}
    for name in MODELS:
        print("Training:", name, flush=True)
        t = perf_counter()
        candidate = fit(name, training, cols)
        seconds = perf_counter() - t
        scores = predict(candidate, valid).cache()
        try:
            comparison[name] = dict(evaluate(scores), training_seconds=seconds)
        finally:
            scores.unpersist(blocking=True)
    winner = max(MODELS, key=lambda k: (comparison[k]["pr_auc"], comparison[k]["f1_score"]))
    print("Selected model:", winner, flush=True)
    dev.unpersist()
    valid.unpersist()

    model_path = str(out / "best_model")
    pred_path = str(out / "predictions")
    fit(winner, weighted(train), cols).write().save(model_path)
    model = PipelineModel.load(model_path)
    distribution(test)
    scores = predict(model, test).cache()
    print("Final test metrics")
    metrics = evaluate(scores)
    if metrics["total_predictions"] != sizes[1]:
        raise ValueError("Prediction count mismatch")
    risk = (scores.groupBy("risk_category")
            .agg(F.count("*").alias("total_orders"), F.avg("risk_score").alias("average_risk_score"),
                 (100 * F.avg(TARGET)).alias("observed_late_pct")).orderBy("risk_category"))
    risk.show()
    (scores.withColumnRenamed(TARGET, "actual_late_delivery")
     .withColumn("model_name", F.lit(winner)).withColumn("model_run_id", F.lit(out.name))
     .write.parquet(pred_path))
    saved = spark.read.parquet(pred_path)
    if saved.count() != sizes[1] or saved.select("order_id").distinct().count() != sizes[1]:
        raise ValueError("Saved predictions failed validation")
    classifier = model.stages[-1]
    if winner == MODELS[0]:
        kind, values = "logistic_regression_coefficient", classifier.coefficients
    else:
        kind, values = "tree_feature_importance", classifier.featureImportances
    importance = sorted([dict(feature=k, value=float(v), type=kind) for k, v in zip(cols, values)],
                        key=lambda row: abs(row["value"]), reverse=True)
    save(out / "feature_importance.json", importance)
    latest = dict(model_run_id=out.name, feature_run_id=meta["run_id"], selected_model=winner,
                  model_path=model_path, prediction_path=pred_path, feature_columns=cols,
                  report_path=str(out / "model_report.json"), test_pr_auc=metrics["pr_auc"],
                  test_roc_auc=metrics["roc_auc"], status="TRAINED_AND_EVALUATED",
                  deployment_status="RESEARCH_ONLY")
    report = dict(latest, quality_run_id=meta["quality_run_id"], feature_count=len(cols),
                  prediction_threshold=0.5, score_calibration="not_evaluated",
                  training_records=sizes[0], testing_records=sizes[1], development_records=nd,
                  validation_records=nv, validation_pending_excluded=sizes[0]-nd-nv,
                  validation_cutoff=datetime.fromtimestamp(cutoff, timezone.utc).isoformat(),
                  selection_metric="validation_pr_auc", candidate_models=comparison,
                  final_test_metrics=metrics, feature_importance=importance,
                  risk_distribution=[row.asDict() for row in risk.collect()],
                  beats_pr_reference_baseline=metrics["pr_auc"] > metrics["positive_class_rate"],
                  prediction_count=sizes[1], invalid_predictions=0, duplicate_predictions=0,
                  execution_seconds=perf_counter()-start, validation_status="PASSED")
    save(out / "model_report.json", report)
    tmp = out / "latest.tmp"
    save(tmp, latest)
    tmp.replace(ML / "latest_model_run.json")
    print("Report:", out / "model_report.json")
    print("ML PIPELINE VALIDATION PASSED")


if __name__ == "__main__":
    run_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_") + uuid4().hex[:8]
    output = ML / "model_runs" / run_id
    output.mkdir(parents=True)
    session = None
    try:
        session = create_spark_session("Olist Delivery Delay Prediction")
        run(session, output)
    except Exception as exc:
        save(output / "error_report.json", dict(status="FAILED", error_message=str(exc)))
        raise
    finally:
        if session is not None:
            session.stop()
