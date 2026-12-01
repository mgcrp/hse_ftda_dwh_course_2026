"""Conservative native Greenplum CSV-log verifier for a documented SQL subset.
Unknown SQL/format is unverified, never guessed to be correct.
"""
import csv
import io
import re
import subprocess
from collections import defaultdict

class UnsupportedAudit(ValueError):
    pass


def parse_gp_csv(text):
    csv.field_size_limit(8 * 1024 * 1024)
    sessions=defaultdict(list)
    labels={}
    for row in csv.reader(io.StringIO(text)):
        if len(row)<25 or row[11]!='seg-1':
            continue
        session=(row[7],row[9])
        message=row[18]
        if not message.startswith('statement: '):
            continue
        sql=message[len('statement: '):].strip().rstrip(';')
        sessions[session].append(sql)
        m=re.fullmatch(r"SET application_name\s*=\s*'hw03:(hw03_[0-9a-f]+)'",sql,re.I)
        if m: labels[session]=m.group(1)
    result=defaultdict(list)
    for session,run in labels.items():
        result[run].extend(sessions[session])
    return dict(result)


def sales_predicate(text):
    if text.strip().lower()=='false': return set()
    literal=r"'((?:[^']|'')*)'"
    term=re.compile(r'\(\s*sales_date\s*=\s*'+literal+r'\s+AND\s+pharmacy_bk\s*=\s*'+literal+r'\s+AND\s+currency\s*=\s*'+literal+r'\s*\)',re.I)
    keys={tuple(v.replace("''", "'") for v in m.groups()) for m in term.finditer(text)}
    remainder=term.sub('K',text)
    if not keys or not re.fullmatch(r'\s*\(\s*K(?:\s+OR\s+K)*\s*\)\s*',remainder,re.I):
        raise UnsupportedAudit('DELETE-предикат вне поддержанного подмножества SQL')
    return keys


def verify_run(sqls,mart,table,scope):
    if not sqls: raise UnsupportedAudit('Не найдена серверная метка run_id')
    if any(re.search(r'\bcontract_(dwh|dm)\s*\.',s,re.I) for s in sqls):
        raise ValueError('DAG читает contract_*')
    target=re.escape(table)
    writes=[]
    for sql in sqls:
        if re.search(r'\b(?:TRUNCATE|INSERT\s+INTO|DELETE\s+FROM|UPDATE|ALTER\s+TABLE|DROP\s+TABLE|CREATE\s+TABLE)\s+'+target+r'\b',sql,re.I):
            writes.append(sql)
    expected={tuple(map(str,x)) for x in scope}
    deletes=set(); exchanges=set(); inserts=0; truncates=0
    for s in writes:
        if re.fullmatch(r'TRUNCATE\s+(?:TABLE\s+)?'+target,s,re.I):
            truncates+=1
        elif re.fullmatch(r'INSERT\s+INTO\s+'+target+r'\s+SELECT\s+\*\s+FROM\s+[a-z_][a-z_0-9]*\.[a-z_][a-z_0-9]*',s,re.I):
            inserts+=1
        elif re.fullmatch(r'DELETE\s+FROM\s+'+target+r'\s+WHERE\s+(.+)',s,re.I|re.S):
            pred=re.fullmatch(r'DELETE\s+FROM\s+'+target+r'\s+WHERE\s+(.+)',s,re.I|re.S).group(1)
            if mart!='sales': raise ValueError('DELETE вместо заявленной стратегии')
            deletes |= sales_predicate(pred)
        elif re.fullmatch(r'ALTER\s+TABLE\s+'+target+r"\s+EXCHANGE\s+PARTITION\s+FOR\s*\(\s*'(\d{4}-\d{2}-\d{2})'\s*\)\s+WITH\s+TABLE\s+[a-z_][a-z_0-9]*\.[a-z_][a-z_0-9]*\s+WITH\s+VALIDATION",s,re.I):
            exchanges.add((re.search(r"'(\d{4}-\d{2}-\d{2})'",s).group(1),))
        else:
            raise UnsupportedAudit('Операция публикации вне поддержанного подмножества SQL')
    if mart=='purchases':
        if not(truncates>=1 and inserts>=1) or exchanges or deletes:
            raise ValueError('Нет полного TRUNCATE + INSERT')
    elif mart=='deliveries':
        if truncates or inserts or deletes or exchanges!=expected:
            raise ValueError(f'Заменены не те партиции: {exchanges}; ожидались {expected}')
    else:
        if truncates or exchanges or inserts<1 or deletes!=expected:
            raise ValueError(f'Delete/insert затронул не те ключи: {deletes}; ожидались {expected}')
    if not any(s.upper()=='COMMIT' for s in sqls):
        raise UnsupportedAudit('Нет завершения транзакции в захваченном журнале')
    return writes


def collect(config,cwd,since):
    cmd=['docker','compose']
    if config.get('project_name'): cmd+=['-p',config['project_name']]
    for path in config.get('compose_files',['docker-compose.yaml']): cmd+=['-f',path]
    cmd+=['logs','--no-color','--no-log-prefix','--since',since,config['audit_service']]
    p=subprocess.run(cmd,cwd=cwd,text=True,capture_output=True,timeout=60)
    if p.returncode: raise UnsupportedAudit('Не удалось прочитать серверные CSV logs')
    return parse_gp_csv(p.stdout)
