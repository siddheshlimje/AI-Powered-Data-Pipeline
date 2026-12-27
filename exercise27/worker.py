"""Single local worker. Accept only named jobs, never shell text or caller paths."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / 'data'
QUEUE = DATA / 'orchestration'
ML = DATA / 'machine_learning'
JOBS = {
    'integrate': ['spark_processing/spark_integrate_orders.py'],
    'optimize': ['spark_processing/spark_performance_optimization.py'],
    'quality': ['data_quality/spark_quality_checks.py'],
    'seller_windows': ['spark_processing/spark_window_functions.py'],
    'monthly_windows': ['spark_processing/spark_monthly_windows.py'],
    'features': ['machine_learning/feature_engineering.py'],
    'delivery_model': ['machine_learning/train_delivery_model.py'],
    'anomaly_model': ['machine_learning/detect_order_anomalies.py'],
    'stream_check': ['streaming/orders.py', 'check']
}
POINTERS = {
    'quality': (DATA/'quality/latest_successful_run.json','run_id'),
    'features': (ML/'latest_feature_run.json','run_id'),
    'delivery_model': (ML/'latest_model_run.json','model_run_id'),
    'anomaly_model': (ML/'latest_anomaly_run.json','run_id')
}


def publish(path, obj):
    tmp = path.with_suffix('.worker_tmp')
    tmp.write_text(json.dumps(obj),encoding='utf8')
    os.replace(tmp,path)


def preflight():
    files = [ROOT / args[0] for args in JOBS.values()]
    files += [ROOT/'spark_processing'/name for name in
              ['spark_utils.py','spark_data_cleaning.py','spark_schemas.py']]
    files += [DATA/'raw/olist'/('olist_'+name+'_dataset.csv')
              for name in ['orders','order_items','products','sellers','customers']]
    bad = [str(p) for p in files if not p.is_file() or not p.stat().st_size]
    if bad:
        raise FileNotFoundError(', '.join(bad))
    for f in files:
        if f.suffix == '.py':
            compile(f.read_bytes(),str(f),'exec')
    import sklearn, pandas, pyarrow, pyspark
    from pyspark.ml.classification import RandomForestClassifier
    subprocess.run(['java','-version'],check=True)
    print('Preflight passed. Spark',pyspark.__version__,'sklearn',sklearn.__version__)


def current(step):
    path,key = POINTERS[step]
    return json.loads(path.read_text())[key] if path.exists() else None


def execute(step,log):
    if step == 'preflight':
        preflight()
        return {}
    command = JOBS[step]
    before = current(step) if step in POINTERS else None
    with log.open('w') as stream:
        proc = subprocess.Popen([sys.executable,'-u',*command],cwd=ROOT,
                                stdout=stream,stderr=subprocess.STDOUT,start_new_session=True)
        try:
            code = proc.wait(timeout=2700)
        except subprocess.TimeoutExpired:
            import signal
            os.killpg(proc.pid,signal.SIGKILL)
            proc.wait()
            raise
    if code:
        raise RuntimeError(f'{step} exited with code {code}. See {log.name}')
    if step in POINTERS:
        after = current(step)
        if not after or before == after:
            raise RuntimeError(f'{step} did not publish a new run ID')
        return {step:after}
    paths = {'integrate':'processed/spark/integrated_orders','optimize':'curated/spark/optimized_orders',
             'seller_windows':'curated/spark/ranked_seller_orders','monthly_windows':'curated/spark/monthly_windows'}
    if step in paths and not any((DATA/paths[step]).rglob('*.parquet')):
        raise ValueError('Expected Parquet output missing')
    if step == 'stream_check' and 'LOCAL CHECK PASSED' not in log.read_text():
        raise ValueError('No successful streaming check found')
    return {}


def process(request):
    if not re.fullmatch('[0-9a-f]{32}',request.stem):
        return
    active = request.with_suffix('.running')
    request.rename(active)
    try:
        msg = json.loads(active.read_text())
        if time.time() > msg['expires']:
            raise ValueError('Expired job request')
        step = msg['step']
        print('Starting',step,active.stem)
        output = execute(step,active.with_suffix('.log'))
        result = {'ok':True,'ids':output}
    except Exception as exc:
        traceback.print_exc()
        result = {'ok':False,'error':str(exc)}
    publish(active.with_suffix('.result'),result)
    active.unlink()
    print(active.stem,result)


def serve():
    QUEUE.mkdir(parents=True,exist_ok=True)
    for active in QUEUE.glob('*.running'):
        if not active.with_suffix('.result').exists():
            publish(active.with_suffix('.result'),{'ok':False,'error':'Worker restarted during job'})
        active.unlink()
    print('Olist worker ready')
    while True:
        (QUEUE/'heartbeat').touch()
        for path in sorted(QUEUE.glob('*.request')):
            process(path)
        time.sleep(2)


if __name__ == '__main__':
    if '--check' in sys.argv:
        preflight()
    else:
        serve()
