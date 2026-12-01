#!/usr/bin/env python3
"""Public HW03 checker: SQL contracts + real Airflow runs over local Compose."""
import argparse
from datetime import date, datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time
import uuid
import yaml
from hw03_db import Database, typed_rows, physical_rows
from hw03_model import MARTS, DEPENDENCIES, calculate, compare, indexed, require
from hw03_airflow import Airflow

HERE=Path(__file__).resolve().parent
CONTRACT=HERE/'hw03_contract.yaml'
if not CONTRACT.exists(): CONTRACT=HERE.parent/'hw03/contract/hw03_contract.yaml'
MAXIMA={'airflow':1, **{f'data.{m}':2 for m in MARTS}, **{f'strategy.{m}':1 for m in MARTS},
        'replay':1,'recovery':1,'changes':1,'orchestration':1}
MANUAL={'bi.connection':1,'bi.purchases':1.5,'bi.deliveries':1.5,'bi.sales':1.5,'bi.demo':.5,'bonus.solo':2,'bonus.dbt':1,'bonus.dq.coverage':1}


def json_default(v):
    if isinstance(v,(Decimal,date,datetime)): return str(v)
    raise TypeError(type(v).__name__)


def fingerprint(v):
    return hashlib.sha256(json.dumps(v,default=json_default,sort_keys=True).encode()).hexdigest()


def is_ancestor(tasks,ancestor,target):
    seen=set(); queue=list(tasks[target]['upstream'])
    while queue:
        node=queue.pop()
        if node==ancestor: return True
        if node in seen: continue
        seen.add(node); queue.extend(tasks[node]['upstream'])
    return False


class Checker:
    def __init__(self, spec, submission, cwd, end):
        self.spec,self.sub,self.cwd,self.end=spec,submission,cwd,end
        require(set(submission.get('physical',{}))==set(MARTS),'physical должен описывать три витрины')
        if 'airflow' in submission:
            require(set(submission['airflow'].get('dags',{}))==set(MARTS),'Нужны три dag_id')
            require(len(set(submission['airflow']['dags'].values()))==3,'У витрин должны быть разные dag_id')
        target=submission['target']; engine=target['engine']
        require(engine in ('greenplum','starrocks','trino','postgres'), 'Unknown SQL engine')
        self.dds=Database(engine,target,60,schema='contract_dwh',catalog=target.get('catalog'))
        self.dm=Database(engine,target,60,schema='contract_dm',catalog=target.get('catalog'))
        self.af=Airflow(submission['airflow'],cwd) if 'airflow' in submission else None
        self.results={k:{'status':'skipped','points':0,'max_points':v} for k,v in MAXIMA.items()}
        self.results.update({k:{'status':'manual','points':0,'max_points':v} for k,v in MANUAL.items()})
        self.results['bonus.dq']={'status':'skipped','points':0,'max_points':1}
        self.events=[]
        self.scenario_started=False
        self.intents=[]
        self.batch_scopes={}
        self.audit_since=datetime.now(timezone.utc).isoformat()

    def result(self,key,status,message='',points=None):
        r=self.results[key]; r.update(status=status,points=r['max_points'] if status=='pass' else 0,message=message)
        if points is not None: r['points']=points
        print(f'{key}: {status} {r["points"]}/{r["max_points"]} {message}',flush=True)

    def check(self,key,fn):
        try:
            fn(); self.result(key,'pass')
            return True
        except Exception as e:
            self.result(key,'fail',str(e)); return False

    def inputs(self,mart):
        return {n:typed_rows(self.dds,n,self.spec['inputs'][n]) for n in DEPENDENCIES[mart]}

    def actual(self,mart):
        view=MARTS[mart]; spec=self.spec['views'][view]
        rows=typed_rows(self.dm,view,spec)
        indexed(rows,spec['key'])
        physical=physical_rows(self.dm,self.sub['physical'][mart],spec)
        compare(rows,physical,spec)
        return rows

    def verify(self,mart):
        inputs=self.inputs(mart)
        expected=calculate(mart,inputs,self.end)
        # Empty/partial source is not enough evidence to award a completed mart.
        require(expected, f'{mart}: нет проверяемых фактов до {self.end}')
        compare(expected,self.actual(mart),self.spec['views'][MARTS[mart]])

    def verify_allow_empty(self,mart):
        compare(calculate(mart,self.inputs(mart),self.end),self.actual(mart),self.spec['views'][MARTS[mart]])

    def inspect(self, data=True):
        for m in (MARTS if data else []): self.check('data.'+m,lambda m=m:self.verify(m))
        for m in MARTS:
            self.result('strategy.'+m,'unverified','Данные проверяются автоматически; механизм записи требует серверного аудита и просмотра кода по checker_protocol.md.')
        if self.af:
            def af_check():
                self.af.execute(['airflow','jobs','check','--job-type','SchedulerJob','--allow-multiple','--limit','100'])
                info=self.af.inspect(); self.events.append({'airflow_inspect':info})
                require(not info['import_errors'],'Ошибки импорта DAG')
                for m,dag in self.sub['airflow']['dags'].items():
                    require(info['dags'][dag]['registered'],f'{dag}: не зарегистрирован scheduler')
                    tasks=info['dags'][dag]['tasks']
                    for role in ('sensor','publish'):
                        require(self.sub['tasks'][m][role] in tasks,f'{dag}: нет задачи {role}')
                    sensor=self.sub['tasks'][m]['sensor']; publish=self.sub['tasks'][m]['publish']
                    require(tasks[sensor]['is_sensor'],f'{dag}: указанная задача не Airflow Sensor')
                    require(tasks[sensor]['mode']=='reschedule' or tasks[sensor]['deferrable'],f'{dag}: сенсор должен освобождать worker')
                    require(tasks[sensor]['timeout'] is not None and float(tasks[sensor]['timeout'])>0,f'{dag}: нужен timeout сенсора')
                    require(info['dags'][dag]['timezone']=='Europe/Moscow',f'{dag}: нужна timezone Europe/Moscow')
                    require(is_ancestor(tasks,sensor,publish),f'{dag}: publish не зависит от sensor')
            self.check('airflow',af_check)

    def fixture(self, case, payload=None):
        cmd=self.sub['commands']['fixture']+[case]
        request={'case_id':self.case_id,'business_date':self.end,**(payload or {})}
        p=subprocess.run(cmd,input=json.dumps(request),cwd=self.cwd,text=True,capture_output=True,timeout=90)
        require(p.returncode==0,f'Fixture {case}: exit {p.returncode}; см. stderr локально')
        response=json.loads(p.stdout)
        require(response.get('case_id')==self.case_id,'Fixture не подтвердила case_id')
        return response

    def trigger(self,mart,batch=None,conf=None,wait=True,success=True):
        dag=self.sub['airflow']['dags'][mart]; run='hw03_'+uuid.uuid4().hex
        batch=batch or run
        params={'business_date':self.end,'batch_id':batch,**(conf or {})}
        if self.sub['target']['engine']=='greenplum' and self.sub['airflow'].get('audit_service'):
            spec=self.spec['views'][MARTS[mart]]
            before=indexed(self.actual(mart),spec['key'])
            after=indexed(calculate(mart,self.inputs(mart),self.end),spec['key']) if success else before
            changed={k for k in set(before)|set(after) if before.get(k)!=after.get(k)}
            scope=sorted({(str(k[0]),) if mart=='deliveries' else tuple(map(str,k)) for k in changed})
            if params.get('mode')=='replay': scope=self.batch_scopes.get((mart,batch),scope)
            self.batch_scopes[(mart,batch)]=scope
            if success: self.intents.append({'mart':mart,'run_id':run,'scope':scope})
        self.af.trigger(dag,run,params)
        self.events.append({'dag_id':dag,'run_id':run,'conf':params})
        if not wait: return run
        state=self.af.wait(dag,run,success)
        self.events.append({'dag_id':dag,'run_id':run,'state':state})
        if success:
            tasks={t['task_id']:t for t in state['tasks']}
            publish=self.sub['tasks'][mart]['publish']
            require(tasks.get(publish,{}).get('state')=='success','Публикация не исполнялась')
            logs=typed_rows(self.dm,'v_refresh_log',self.spec['views']['v_refresh_log'])
            found=[r for r in logs if r['dag_id']==dag and r['run_id']==run]
            require(len(found)==1 and found[0]['status']=='success' and found[0]['batch_id']==batch,'Нет успешной записи журнала запуска')
            row=found[0]
            require(str(row['business_date'])==self.end,'В журнале неверная business_date')
            require(row['strategy']=={'purchases':'full','deliveries':'partition','sales':'delete_insert'}[mart],'В журнале неверная strategy')
            require(row['rows_written']>=0,'Отрицательное rows_written')
            require(isinstance(json.loads(row['scope_json']),list),'scope_json должен быть массивом')
        return run,state

    def snapshot(self):
        return {m:self.actual(m) for m in MARTS}

    def unchanged(self,before):
        for m in MARTS: compare(before[m],self.actual(m),self.spec['views'][MARTS[m]])

    def scenario(self,dq=False):
        require(self.sub.get('scenario',{}).get('disposable') is True,'Нужна scenario.disposable: true в манифесте отдельного стенда')
        require(self.af is not None,'Нужен airflow в манифесте')
        info=self.af.inspect()
        require(all(d['paused'] for d in info['dags'].values()),'Сценарные DAG должны быть paused до начала проверки')
        self.scenario_started=True
        self.case_id='C'+uuid.uuid4().hex[:12]
        self.fixture('seed')
        # The seed contract is checked independently; arbitrary student data isn't an oracle.
        validate_seed(self.inputs('purchases'),self.inputs('deliveries'),self.inputs('sales'),self.case_id,self.end)
        initial={}
        for m in MARTS:
            initial[m]=self.trigger(m)
            self.check('data.'+m,lambda m=m:self.verify(m))
        baseline=self.snapshot()
        def replay():
            for m in MARTS:
                run=initial[m][0]
                self.trigger(m,batch=run,conf={'mode':'replay'})
                compare(baseline[m],self.actual(m),self.spec['views'][MARTS[m]])
        self.check('replay',replay)
        def changes():
            for case in ('correct','move','delete'):
                before={m:self.inputs(m) for m in MARTS}
                self.fixture(case)
                validate_seed(self.inputs('purchases'),self.inputs('deliveries'),self.inputs('sales'),self.case_id,self.end,case)
                require(any(fingerprint(before[m])!=fingerprint(self.inputs(m)) for m in MARTS),'Fixture не изменила DDS')
                for m in MARTS:
                    self.trigger(m); self.verify_allow_empty(m)
        self.check('changes',changes)
        def recovery():
            # Restore deleted facts: retry must exercise nonempty partition/key writes.
            self.fixture('seed')
            validate_seed(self.inputs('purchases'),self.inputs('deliveries'),self.inputs('sales'),self.case_id,self.end)
            for m in MARTS:
                run,state=self.trigger(m,conf={'test_fail_once':'after_publish'})
                publish=self.sub['tasks'][m]['publish']
                require(any(t['task_id']==publish and t['try_number']>=2 for t in state['tasks']),'Не было повторной попытки публикации')
                self.verify_allow_empty(m)
        self.check('recovery',recovery)
        def orchestration():
            for m in MARTS:
                self.fixture('hold',{'mart':m})
                before=self.snapshot()
                run=self.trigger(m,wait=False)
                dag=self.sub['airflow']['dags'][m]
                deadline=time.monotonic()+self.af.timeout
                waiting=False
                while time.monotonic()<deadline:
                    state=self.af.state(dag,run)
                    tasks={t['task_id']:t for t in (state or {}).get('tasks',[])}
                    sensor=tasks.get(self.sub['tasks'][m]['sensor'],{}).get('state')
                    publish=tasks.get(self.sub['tasks'][m]['publish'],{}).get('state')
                    require(publish not in ('running','success'),'Публикация началась до готовности DDS')
                    if sensor in ('up_for_reschedule','deferred','running'):
                        waiting=True; break
                    require((state or {}).get('state')!='failed','Сенсор упал вместо ожидания')
                    time.sleep(self.af.poll)
                require(waiting,'Не наблюдалось ожидание сенсора')
                # Observe a second sample; a transient running state is not proof of waiting.
                time.sleep(self.af.poll)
                state=self.af.state(dag,run)
                require(all(t['state'] not in ('running','success') for t in state['tasks'] if t['task_id']==self.sub['tasks'][m]['publish']),'Публикация обошла сенсор')
                self.unchanged(before)
                self.fixture('release',{'mart':m})
                self.af.wait(dag,run); self.verify_allow_empty(m)
            info=self.af.inspect()
            for d in info['dags'].values():
                require(d['schedule'] in ('@daily','0 0 * * *'),'Требуется ежедневное расписание @daily / 0 0 * * *')
        self.check('orchestration',orchestration)
        if dq:
            self.check('bonus.dq',self.dq)

    def dq(self):
        info=self.af.inspect()
        for m in MARTS:
            task=self.sub['tasks'][m].get('dq'); dag=self.sub['airflow']['dags'][m]
            require(task in info['dags'][dag]['tasks'],'Не указана DQ-задача')
            require(is_ancestor(info['dags'][dag]['tasks'],task,self.sub['tasks'][m]['publish']),'Публикация не зависит от DQ')
        for m in MARTS:
            # restore seeded valid records if a previous scenario deleted the fixture facts
            self.fixture('seed')
            for x in MARTS: self.trigger(x)
            before=self.snapshot()
            self.fixture('dq_bad',{'mart':m})
            try:
                # Prove that input actually contains a defect, not merely a fixture acknowledgement.
                invalid=False
                try: calculate(m,self.inputs(m),self.end)
                except ValueError: invalid=True
                require(invalid,'Fixture DQ не создала проверяемый дефект DDS')
                run,state=self.trigger(m,success=False)
                require(state['state']=='failed','DQ не остановила DAG')
                task=self.sub['tasks'][m].get('dq')
                require(task and any(t['task_id']==task and t['state']=='failed' for t in state['tasks']),'Не упала задача DQ')
                publish=self.sub['tasks'][m]['publish']
                require(all(t['state'] not in ('success','running') for t in state['tasks'] if t['task_id']==publish),'Плохие данные опубликованы')
                self.unchanged(before)
                logs=typed_rows(self.dm,'v_dq_results',self.spec['views']['v_dq_results'])
                errors=[r for r in logs if r['run_id']==run and r['status']=='fail' and r['violation_count']>0 and self.case_id in r['sample_keys']]
                require(errors,'Нет отчёта DQ с ключами дефектных данных')
                refresh=typed_rows(self.dm,'v_refresh_log',self.spec['views']['v_refresh_log'])
                require(not any(r['run_id']==run and r['status']=='success' for r in refresh),'Успешный checkpoint после ошибки DQ')
            finally:
                self.fixture('dq_fix',{'mart':m})
            self.trigger(m); self.verify_allow_empty(m)

    def audit(self):
        if not self.intents: return
        from hw03_audit import collect,verify_run,UnsupportedAudit
        # CSV forwarding to Docker stdout can lag behind a committed DagRun.
        # Retry reading evidence; never retry the student DAG or infer missing SQL.
        outcomes={}
        for attempt in range(5):
            try:
                logs=collect(self.sub['airflow'],self.cwd,self.audit_since)
            except Exception as e:
                outcomes={m:('unverified',str(e),[]) for m in MARTS}
            else:
                for m in MARTS:
                    run=''
                    try:
                        intents=[x for x in self.intents if x['mart']==m]
                        require(intents,'Нет наблюдаемых запусков')
                        target=self.sub['physical'][m]
                        evidence=[]
                        for x in intents:
                            run=x['run_id']
                            writes=verify_run(logs.get(run,[]),m,target['schema']+'.'+target['table'],x['scope'])
                            evidence.append({'run_id':run,'writes':writes,'scope':x['scope']})
                        outcomes[m]=('pass','Серверный CSV-аудит: подтверждено поддержанное подмножество SQL',evidence)
                    except UnsupportedAudit as e: outcomes[m]=('unverified',run+': '+str(e),[])
                    except Exception as e: outcomes[m]=('fail',run+': '+str(e),[])
            if all(x[0]=='pass' for x in outcomes.values()) or attempt==4: break
            time.sleep(3)
        for m,(status,message,evidence) in outcomes.items():
            if evidence: self.events.append({'native_audit':m,'evidence':evidence})
            self.result('strategy.'+m,status,message)

    def report(self):
        return {'version':1,'business_date':self.end,'results':self.results,'events':self.events,
                'confirmed_points':sum(r['points'] for r in self.results.values()),
                'base_max':20,'bonus_max':5,'audit_since':self.audit_since,'audit_intents':self.intents,
                'note':'unverified/manual не начисляют баллы автоматически. Стратегия требует серверных доказательств; см. checker_protocol.md.'}


def validate_seed(p,d,s,prefix,end,case='seed'):
    """Fixture must expose the exact public seed payload, not an arbitrary mutation."""
    from hw03_fixture import expected_case
    expected=expected_case(prefix,end,case)
    combined={**p,**d,**s}
    # Strict comparison of all fixture rows and all contract input columns.
    spec=yaml.safe_load(CONTRACT.read_text())
    for name, rows in expected.items():
        key=spec['inputs'][name]['key']
        actual=[r for r in combined[name] if str(r[key[0]]).startswith(prefix)]
        normalized=[]
        from hw03_fixture import decode_row
        for row in rows: normalized.append(decode_row(row,spec['inputs'][name]['columns']))
        compare(normalized,actual,spec['inputs'][name])


def self_test():
    spec=yaml.safe_load(CONTRACT.read_text())
    require(set(spec['marts'])==set(MARTS),'marts mismatch')
    require(sum(MAXIMA.values())==14,'score mismatch')
    from hw03_fixture import seed_rows,decode_row
    data={n:[decode_row(r,spec['inputs'][n]['columns']) for r in rows] for n,rows in seed_rows('CHECK','2026-11-15').items()}
    for m in MARTS:
        rows=calculate(m,data,'2026-11-15')
        require(rows,f'{m}: empty oracle')
        require(set(rows[0])==set(spec['views'][MARTS[m]]['columns']),f'{m}: columns mismatch')
    print('self-test: OK (контракт, формулы, поля, шкала)')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--self-test',action='store_true'); p.add_argument('--submission',type=Path)
    p.add_argument('--business-date',type=date.fromisoformat); p.add_argument('--scenario',action='store_true')
    p.add_argument('--dq',action='store_true'); p.add_argument('--json',type=Path)
    a=p.parse_args()
    if a.self_test: self_test(); return 0
    p.error('--dq требует --scenario') if a.dq and not a.scenario else None
    if not a.submission or not a.business_date: p.error('Нужны --submission и --business-date')
    path=a.submission.resolve(); sub=yaml.safe_load(path.read_text())
    c=Checker(yaml.safe_load(CONTRACT.read_text()),sub,path.parent,a.business_date.isoformat())
    try:
        c.inspect(data=not a.scenario)
        if a.scenario:
            c.scenario(a.dq)
            c.audit()
    except Exception as e:
        c.events.append({'fatal':str(e)}); print(f'BLOCKED: {e}',file=sys.stderr)
        for k in MAXIMA:
            if c.results[k]['status']=='skipped': c.result(k,'blocked',str(e))
    finally:
        if c.scenario_started and c.af:
            try: c.af.close()
            except Exception as e: c.events.append({'cleanup_error':str(e)})
        c.dds.close(); c.dm.close()
    report=c.report()
    if a.json:
        a.json.parent.mkdir(parents=True,exist_ok=True)
        a.json.write_text(json.dumps(report,ensure_ascii=False,indent=2,default=json_default)+'\n')
    return int(any(r['status'] in ('fail','blocked') for r in c.results.values()) or any('fatal' in e for e in c.events))

if __name__=='__main__': sys.exit(main())
