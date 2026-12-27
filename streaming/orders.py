"""Olist lab 26. Spark Kafka source and sink, local transactional micro-batches."""
import argparse
import json
import math
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import joblib
import numpy as np
import pandas as pd
import sklearn

ROOT = Path(__file__).resolve().parents[1]
ML = ROOT / "data/machine_learning"
OUT = ROOT / "data/streaming"
STATE = Path("/state")
TOPIC = "olist.orders.v1"
BROKER = "kafka:9092"
FIELDS = ["total_product_value", "total_freight_value", "freight_ratio",
          "total_items", "unique_products", "unique_sellers"]


def load():
    pointer = ML / "latest_anomaly_run.json"
    if not pointer.is_file():
        raise FileNotFoundError("Run Exercise 25 first. Missing " + str(pointer))
    meta = json.loads(pointer.read_text())
    if meta["status"] != "PASSED":
        raise ValueError("Exercise 25 did not pass")
    run = meta["run_id"]
    folder = ML / "anomaly_runs" / run
    # Load only the model you generated locally in Exercise 25.
    bundle = joblib.load(folder / "isolation_forest.joblib")
    if (bundle["features"] != FIELDS or bundle["transform"] != "log1p"
            or bundle["sklearn_version"] != sklearn.__version__
            or bundle["feature_run_id"] != meta["feature_run_id"]):
        raise ValueError("Model or environment mismatch. Check Exercise 25.")
    return run, folder, bundle


def events(folder, count):
    # Exercise 25 sorts by anomaly score. Restore purchase order before sampling.
    df = pd.read_parquet(folder / "scored_orders.parquet",
                         columns=["order_id", "order_purchase_timestamp"] + FIELDS)
    df = df.sort_values(["order_purchase_timestamp","order_id"]).head(count)
    if len(df) != count or not df.order_id.is_unique:
        raise ValueError("Insufficient distinct orders")
    replay = uuid4().hex
    result = []
    for row in df.to_dict("records"):
        oid = row.pop("order_id")
        ts = row.pop("order_purchase_timestamp").isoformat()
        event = dict(row, order_id=oid, event_id=replay+"-"+oid,
                     purchase_time=ts, replay_id=replay, version=1)
        result.append((oid, json.dumps(event, allow_nan=False)))
    invalid = dict(event, event_id=replay+"-invalid", total_freight_value=-1)
    return replay, result + [result[0], (oid,json.dumps(invalid))]


def validate(raw, key):
    event = json.loads(raw)
    if not isinstance(event,dict) or event.get("version") != 1:
        raise ValueError("unsupported event")
    for field in ("order_id","event_id","replay_id","purchase_time"):
        if not isinstance(event.get(field),str) or not event[field].strip():
            raise ValueError("missing "+field)
    if key != event["order_id"]:
        raise ValueError("key mismatch")
    if datetime.fromisoformat(event["purchase_time"]).tzinfo is None:
        raise ValueError("timestamp needs timezone")
    for col in FIELDS:
        x = event.get(col)
        if type(x) not in (int,float) or not math.isfinite(x) or x < 0:
            raise ValueError("invalid "+col)
    for col in FIELDS[3:]:
        if event[col] < 1 or not float(event[col]).is_integer():
            raise ValueError("invalid count")
    if max(event["unique_products"],event["unique_sellers"]) > event["total_items"]:
        raise ValueError("inconsistent item counts")
    price = event["total_product_value"]
    if price <= 0 or abs(event["total_freight_value"]/price-event["freight_ratio"]) > 0.000001:
        raise ValueError("invalid price or freight ratio")
    return event


def init(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS ledger(
        partition_id INTEGER, kafka_offset INTEGER, batch_id INTEGER,
        replay_id TEXT, event_id TEXT, order_id TEXT, status TEXT,
        reason TEXT, score REAL, severity TEXT, model_run TEXT, raw TEXT,
        PRIMARY KEY(partition_id, kafka_offset));
    CREATE UNIQUE INDEX IF NOT EXISTS once_per_event
        ON ledger(event_id) WHERE status='scored';
    """)


def process(db, rows, batch, run, bundle):
    # A replayed Kafka offset is ignored. A new offset with the same event ID
    # is audited as duplicate. Both operations share one transaction.
    pending, seen = [], {}
    with db:
        for part, offset, key, raw in rows:
            if db.execute("SELECT 1 FROM ledger WHERE partition_id=? AND kafka_offset=?",
                          (part,offset)).fetchone():
                continue
            try:
                e = validate(raw,key)
            except (ValueError,TypeError,OverflowError) as exc:
                try:
                    data = json.loads(raw)
                    rid = data.get("replay_id") if isinstance(data,dict) else None
                except (ValueError,TypeError):
                    rid = None
                db.execute("INSERT INTO ledger VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                           (part,offset,batch,rid if isinstance(rid,str) else None,
                            None,key,"invalid",str(exc),None,None,run,raw))
                continue
            eid = e["event_id"]
            prev = seen.get(eid) or db.execute(
                "SELECT raw FROM ledger WHERE event_id=? AND status='scored'",(eid,)).fetchone()
            if prev:
                same = json.loads(prev[0]) == e
                db.execute("INSERT INTO ledger VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                           (part,offset,batch,e["replay_id"],eid,key,
                            "duplicate" if same else "invalid","event ID already seen",
                            None,None,run,raw))
            else:
                seen[eid] = (raw,)
                pending.append((part,offset,e,raw))
        if pending:
            x = np.log1p(np.array([[e[c] for c in FIELDS] for _,_,e,_ in pending],dtype=float))
            scores = -bundle["forest"].score_samples(x)
            ref = bundle["reference_scores"]
            for (part,offset,e,raw),score in zip(pending,scores,strict=True):
                tail = (len(ref)-np.searchsorted(ref,score,side="left"))/len(ref)
                severity = next((k for k,v in bundle["bands"].items() if tail <= v),"NORMAL")
                db.execute("INSERT INTO ledger VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                           (part,offset,batch,e["replay_id"],e["event_id"],e["order_id"],
                            "scored",None,float(score),severity,run,raw))
    print("Committed batch",batch,"new scores",len(pending))


def export(db, replay=None, count=None):
    OUT.mkdir(parents=True,exist_ok=True)
    where, args = (" WHERE replay_id=?", (replay,)) if replay else ("",())
    df = pd.read_sql_query("SELECT * FROM ledger"+where+" ORDER BY partition_id,kafka_offset",
                           db,params=args)
    folder = OUT / (replay or "all_events")
    folder.mkdir(exist_ok=True)
    for status in ["scored","invalid","duplicate"]:
        df[df.status==status].to_parquet(folder/(status+".parquet"),index=False)
    summary = dict(replay_id=replay, records=len(df),counts=df.status.value_counts().to_dict(),
                   severity=df.severity.value_counts().to_dict(),
                   model_runs=df.model_run.unique().tolist())
    passed = (summary["counts"].get("scored",0)==count
              and summary["counts"].get("invalid",0)==1
              and summary["counts"].get("duplicate",0)>=1)
    if replay:
        summary["demo_passed"] = passed
    report = json.dumps(summary,indent=2)
    (folder/"report.json").write_text(report)
    print(report)
    if replay and not passed:
        raise ValueError("Unexpected counts. Inspect the Parquet outputs.")
    if replay:
        (OUT/"latest_demo.json").write_text(report)
        print("KAFKA DEMO PASSED")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode",choices=["demo","send","listen","drain","report","check"])
    parser.add_argument("--count",type=int,default=100)
    args = parser.parse_args()
    if not 1 <= args.count <= 1000:
        parser.error("count must be between 1 and 1000")
    if args.mode=="report":
        with sqlite3.connect(STATE/"events.db") as db:
            init(db)
            export(db)
        return
    run, folder, bundle = load()
    replay = None
    if args.mode in ("check","demo","send"):
        rid, pairs = events(folder,args.count)
        if args.mode=="check":
            with sqlite3.connect(":memory:") as db:
                init(db)
                rows = [(0,i,k,v) for i,(k,v) in enumerate(pairs)]
                process(db,rows,0,run,bundle)
                process(db,rows,0,run,bundle)
                counts = dict(db.execute("SELECT status,count(*) FROM ledger GROUP BY status"))
                if counts != dict(scored=args.count,duplicate=1,invalid=1):
                    raise ValueError(counts)
                print("LOCAL CHECK PASSED", counts)
            return
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[2]").appName("Olist26")
             .config("spark.sql.shuffle.partitions","3").config("spark.ui.enabled","false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.mode in ("demo","send"):
            source = spark.createDataFrame(pairs,"key string, value string").coalesce(1)
            (source.write.format("kafka").option("kafka.bootstrap.servers",BROKER)
             .option("topic",TOPIC).save())
            print("Sent",len(pairs),"events. Replay:",rid)
            if args.mode=="send":
                return
            replay=rid
        stream = (spark.readStream.format("kafka").option("kafka.bootstrap.servers",BROKER)
                  .option("subscribe",TOPIC).option("startingOffsets","earliest")
                  .option("maxOffsetsPerTrigger",40).option("failOnDataLoss","true").load()
                  .selectExpr("partition","offset","CAST(key AS STRING)","CAST(value AS STRING)"))
        def sink(frame,batch_id):
            rows = sorted(tuple(r) for r in frame.collect())
            with sqlite3.connect(STATE/"events.db") as db:
                init(db)
                process(db,rows,batch_id,run,bundle)
        writer = stream.writeStream.option("checkpointLocation",str(STATE/"checkpoint")).foreachBatch(sink)
        query = (writer.trigger(processingTime="5 seconds") if args.mode=="listen"
                 else writer.trigger(availableNow=True)).start()
        query.awaitTermination()
        with sqlite3.connect(STATE/"events.db") as db:
            init(db)
            export(db,replay,args.count)
    finally:
        spark.stop()


if __name__=="__main__":
    main()
