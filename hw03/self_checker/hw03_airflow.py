"""Teacher-owned Airflow 2.11 CLI/metadata adapter. No student HTTP API."""
import json
import subprocess
import time

# Executes in the configured Airflow container, using its own configuration.
INSPECTOR = r'''
import json, sys
from airflow import __version__
from airflow.models import DagBag, DagRun, TaskInstance, DagModel
from airflow.sensors.base import BaseSensorOperator
from airflow.utils.session import create_session
p=json.loads(sys.argv[1]); op=p['op']
if not __version__.startswith('2.11.'):
    raise RuntimeError('Supported Airflow: 2.11.x; got '+__version__)
if op == 'inspect':
    bag=DagBag(include_examples=False)
    dags={}
    for name in p['dags']:
        d=bag.get_dag(name)
        if d is None: raise RuntimeError('DAG missing: '+name)
        with create_session() as session:
            model=session.query(DagModel).filter(DagModel.dag_id==name).one_or_none()
            paused=True if model is None else model.is_paused
            registered=model is not None and model.is_active
        dags[name]={'paused':paused,'registered':registered,'schedule':str(d.schedule_interval), 'timezone':str(d.timezone), 'max_active_runs':d.max_active_runs, 'tasks':{
            t.task_id:{'class':type(t).__name__,'is_sensor':isinstance(t,BaseSensorOperator), 'upstream':sorted(t.upstream_task_ids),
                       'retries':t.retries,'trigger_rule':str(t.trigger_rule), 'mode':getattr(t,'mode',None), 'timeout':getattr(t,'timeout',None), 'deferrable':getattr(t,'deferrable',False)} for t in d.tasks}}
    result={'version':__version__,'import_errors':{str(k):str(v) for k,v in bag.import_errors.items()},'dags':dags}
elif op == 'state':
    with create_session() as session:
        run=session.query(DagRun).filter(DagRun.dag_id==p['dag_id'],DagRun.run_id==p['run_id']).one_or_none()
        result=None if run is None else {'state':run.state,'run_type':str(run.run_type),'tasks':[
            {'task_id':t.task_id,'state':t.state,'try_number':t.try_number}
            for t in session.query(TaskInstance).filter(TaskInstance.dag_id==p['dag_id'],TaskInstance.run_id==p['run_id']).all()]}
else: raise RuntimeError('Unsupported operation')
print('HW03_JSON='+json.dumps(result, default=str))
'''


def extract_json(text, marker=None):
    if marker:
        lines = [l[len(marker):] for l in text.splitlines() if l.startswith(marker)]
        if len(lines) != 1:
            raise ValueError('Нет однозначного ответа инспектора Airflow')
        return json.loads(lines[0])
    return json.loads(text)


class Airflow:
    def __init__(self, config, cwd):
        self.config, self.cwd = config, cwd
        self.prefix = ['docker','compose']
        if config.get('project_name'):
            self.prefix += ['-p',config['project_name']]
        for path in config.get('compose_files',['docker-compose.yaml']):
            self.prefix += ['-f',path]
        self.prefix += ['exec','-T',config['service']]
        self.timeout = config.get('timeout_seconds',300)
        self.poll = config.get('poll_seconds',3)

    def execute(self, args, timeout=60):
        p = subprocess.run(self.prefix+args, cwd=self.cwd, text=True, capture_output=True, timeout=timeout)
        if p.returncode:
            # Never print container environment or connection strings.
            raise RuntimeError(f'Airflow command {args[0:3]} failed (exit {p.returncode}); inspect container logs')
        return p.stdout

    def inspect(self):
        return self.rpc({'op':'inspect','dags':list(self.config['dags'].values())})

    def rpc(self, payload):
        return extract_json(self.execute(['python','-c',INSPECTOR,json.dumps(payload)]), 'HW03_JSON=')

    def state(self, dag, run):
        return self.rpc({'op':'state','dag_id':dag,'run_id':run})

    def trigger(self, dag, run, conf):
        self.execute(['airflow','dags','unpause',dag])
        self.execute(['airflow','dags','trigger',dag,'--run-id',run,'--conf',json.dumps(conf),'--output','json'])

    def wait(self, dag, run, success=True):
        deadline = time.monotonic()+self.timeout
        while time.monotonic()<deadline:
            s=self.state(dag,run)
            if s and s['state'] in ('success','failed'):
                if success and s['state'] != 'success':
                    raise ValueError(f'{dag}/{run}: failed; tasks={s["tasks"]}')
                return s
            time.sleep(self.poll)
        raise TimeoutError(f'{dag}/{run}: timeout after {self.timeout}s')

    def close(self):
        # Scenario contract: all three DAGs must initially be paused in this isolated copy.
        for dag in self.config['dags'].values():
            self.execute(['airflow','dags','pause',dag])
