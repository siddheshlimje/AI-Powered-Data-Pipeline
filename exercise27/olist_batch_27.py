"""Copy this file to airflow/dags. Airflow orchestrates one local lab worker."""
from datetime import datetime, timedelta, timezone
try:
    from airflow.sdk import dag, task
except ImportError:
    from airflow.decorators import dag, task


@dag(dag_id='olist_batch_27',start_date=datetime(2025,1,1,tzinfo=timezone.utc),
     schedule=None,catchup=False,max_active_runs=1,max_active_tasks=1,
     default_args={'retries':1,'retry_delay':timedelta(minutes=2),
                   'execution_timeout':timedelta(minutes=55)},
     tags=['olist','exercise27'])
def olist_batch():
    @task
    def warehouse():
        import subprocess, sys
        subprocess.run([sys.executable,'-u','sql/validate_pipeline.py'],
                       cwd='/opt/project',check=True,timeout=300)
        return {}

    @task
    def dispatch(step, previous):
        import json, time, uuid
        from pathlib import Path
        q = Path('/opt/project/data/orchestration')
        heartbeat = q/'heartbeat'
        if not heartbeat.exists() or time.time()-heartbeat.stat().st_mtime > 90:
            raise RuntimeError('Worker unavailable or busy. Check docker compose -p olist27 -f docker-compose.exercise27.yml logs worker')
        path = q/uuid.uuid4().hex
        tmp = path.with_suffix('.airflow_tmp')
        tmp.write_text(json.dumps({'step':step,'expires':time.time()+90}))
        tmp.replace(path.with_suffix('.request'))
        result = path.with_suffix('.result')
        log = path.with_suffix('.log')
        print('Worker log:',log,flush=True)
        deadline = time.monotonic()+3000
        while not result.exists():
            if time.monotonic() > deadline:
                raise TimeoutError('Worker timed out. Inspect '+str(log))
            time.sleep(4)
        response = json.loads(result.read_text())
        if log.exists():
            with log.open('rb') as f:
                f.seek(max(0,log.stat().st_size-2500))
                print(f.read().decode(errors='replace'))
        if not response['ok']:
            raise RuntimeError(response['error'])
        return {**previous,**response['ids']}

    @task
    def verify(ids):
        import json
        from pathlib import Path
        root = Path('/opt/project/data')
        ml = root/'machine_learning'
        quality = json.loads((root/'quality/latest_successful_run.json').read_text())
        feature = json.loads((ml/'latest_feature_run.json').read_text())
        model = json.loads((ml/'latest_model_run.json').read_text())
        anomaly = json.loads((ml/'latest_anomaly_run.json').read_text())
        if not (quality['run_id']==ids['quality']==feature['quality_run_id']
                and feature['run_id']==ids['features']==model['feature_run_id']==anomaly['feature_run_id']
                and model['model_run_id']==ids['delivery_model']
                and anomaly['run_id']==ids['anomaly_model']):
            raise ValueError('Mismatched output versions. Check for concurrent manual runs.')
        m = json.loads((ml/'model_runs'/ids['delivery_model']/'model_report.json').read_text())
        a = json.loads((ml/'anomaly_runs'/ids['anomaly_model']/'anomaly_report.json').read_text())
        if m['validation_status']!='PASSED' or a['output_validation']!='PASSED':
            raise ValueError('Model output validation failed')
        report = {**ids,'quality_status':quality['status'],'model':model['selected_model'],
                  'test_recall':m['final_test_metrics']['recall'],'flagged_orders':a['flagged_orders'],
                  'stream_check':'local only','deployment':'research only'}
        path = root/'orchestration'/('verified_'+ids['features']+'.json')
        path.write_text(json.dumps(report,indent=2))
        print(report)
        return report

    prior = warehouse()
    for step in ['preflight','integrate','optimize','quality','seller_windows','monthly_windows',
                 'features','delivery_model','anomaly_model','stream_check']:
        prior = dispatch.override(task_id=step)(step,prior)
    verify(prior)


olist_batch_27 = olist_batch()
