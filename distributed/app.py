"""PostgreSQL-backed admission, fair scheduling, outbox, and leased execution."""
import hashlib
import json
import os
import random
import time
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pika
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

DSN=os.getenv('DATABASE_URL','postgresql://crashproof:crashproof@localhost:5432/crashproof')
QUEUE_URL=os.getenv('QUEUE_URL','amqp://guest:guest@localhost:5672/%2F')
QUEUE_NAME=os.getenv('QUEUE_NAME','crashproof.dispatch')
PROVIDER_URL=os.getenv('PROVIDER_URL','http://localhost:8090')
LEASE=int(os.getenv('LEASE_SECONDS','15'))
MAX_QUEUE=int(os.getenv('MAX_QUEUE','10000'))

def db(): return psycopg.connect(DSN,row_factory=dict_row)
def init():
    with db() as c: c.execute(Path(__file__).with_name('schema.sql').read_text())
def event(c,rid,kind,detail=None): c.execute('INSERT INTO events(run_id,kind,detail) VALUES(%s,%s,%s)',(rid,kind,Jsonb(detail or {})))
class RateLimited(Exception): pass

def token_hash(token): return hashlib.sha256(token.encode()).hexdigest()
def tenant(ident,token,concurrency=4,weight=1):
    if not ident or not token or concurrency<1 or weight<1: raise ValueError('invalid tenant')
    with db() as c: c.execute('INSERT INTO tenants(id,token_hash,concurrency,weight) VALUES(%s,%s,%s,%s) ON CONFLICT(id) DO UPDATE SET token_hash=excluded.token_hash,concurrency=excluded.concurrency,weight=excluded.weight',(ident,token_hash(token),concurrency,weight))
def authenticate(token):
    with db() as c:
        r=c.execute('SELECT id FROM tenants WHERE token_hash=%s',(token_hash(token),)).fetchone()
        return r['id'] if r else None

def validate(data):
    if not isinstance(data,dict) or set(data)-{'query','steps','priority','timeout_seconds','max_attempts'}: raise ValueError('invalid fields')
    query=data.get('query'); steps=data.get('steps',[{'type':'fake_api'}])
    if not isinstance(query,str) or not 1<=len(query)<=2000: raise ValueError('query must contain 1–2000 characters')
    if not isinstance(steps,list) or not 1<=len(steps)<=20: raise ValueError('steps must contain 1–20 steps')
    for step in steps:
        if not isinstance(step,dict) or set(step)-{'type','duration_ms'} or step.get('type') not in ('sleep','cpu','fake_api'): raise ValueError('invalid step')
        ms=step.get('duration_ms',0)
        if type(ms)!=int or not 0<=ms<=1800000: raise ValueError('invalid duration_ms')
    def number(name,default,lo,hi):
        value=data.get(name,default)
        if type(value)!=int or not lo<=value<=hi: raise ValueError('invalid '+name)
        return value
    return steps,number('priority',0,0,2),number('timeout_seconds',1800,1,1800),number('max_attempts',3,1,10)

def submit(tid,key,data):
    if not isinstance(key,str) or not 1<=len(key)<=128: raise ValueError('invalid idempotency key')
    steps,priority,timeout,attempts=validate(data)
    request=json.dumps(data,sort_keys=True,separators=(',',':')); digest=hashlib.sha256(request.encode()).hexdigest(); rid='run_'+uuid.uuid4().hex
    with db() as c:
        # Serializes admission decisions per tenant and avoids conflicting idempotency inserts.
        account=c.execute('SELECT * FROM tenants WHERE id=%s FOR UPDATE',(tid,)).fetchone()
        old=c.execute('SELECT id,request_hash FROM runs WHERE tenant=%s AND idem=%s',(tid,key)).fetchone()
        if old:
            if old['request_hash']!=digest: raise ValueError('idempotency key already used with different input')
            return old['id'],False
        # Per-tenant quota keeps admission cheap and prevents a tenant filling the queue.
        now=c.execute('SELECT clock_timestamp() AS current').fetchone()['current']
        tokens=min(account['burst'],account['tokens']+max(0,(now-account['token_updated']).total_seconds())*account['rate_per_second'])
        if tokens<1: raise RateLimited('tenant submission rate exceeded')
        c.execute('UPDATE tenants SET tokens=%s,token_updated=%s WHERE id=%s',(tokens-1,now,tid))
        active=c.execute("SELECT count(*) AS n FROM runs WHERE tenant=%s AND status IN ('QUEUED','DISPATCHED','RUNNING')",(tid,)).fetchone()['n']
        if active>=MAX_QUEUE: raise OverflowError('tenant queue capacity reached')
        if active==0:
            c.execute("""UPDATE tenants SET virtual_finish=GREATEST(virtual_finish,COALESCE(
                (SELECT min(t.virtual_finish) FROM tenants t WHERE EXISTS
                 (SELECT 1 FROM runs r WHERE r.tenant=t.id AND r.status IN ('QUEUED','DISPATCHED','RUNNING'))),virtual_finish)) WHERE id=%s""",(tid,))
        payload=dict(data); payload['steps']=steps
        c.execute("INSERT INTO runs(id,tenant,idem,request_hash,payload,status,priority,max_attempts,deadline) VALUES(%s,%s,%s,%s,%s,'QUEUED',%s,%s,now()+(%s * interval '1 second'))",(rid,tid,key,digest,Jsonb(payload),priority,attempts,timeout)); event(c,rid,'accepted')
    return rid,True

def unresolved(c,rid,status):
    if status in ('CANCELLED','TIMED_OUT','FAILED') and c.execute("SELECT 1 FROM effects WHERE run_id=%s AND status='INTENT'",(rid,)).fetchone(): return 'NEEDS_RECONCILIATION'
    return status

def cancel(tid,rid):
    with db() as c:
        r=c.execute('SELECT * FROM runs WHERE tenant=%s AND id=%s FOR UPDATE',(tid,rid)).fetchone()
        if not r:return None
        if r['status'] in ('QUEUED','DISPATCHED','RUNNING') and not r['cancelled']:
            status=unresolved(c,rid,'CANCELLED') if r['status']!='RUNNING' else 'RUNNING'
            c.execute('UPDATE runs SET cancelled=true,status=%s,updated=now() WHERE id=%s',(status,rid)); event(c,rid,'cancellation_requested',{'status':status})
        return status if r['status'] in ('QUEUED','DISPATCHED','RUNNING') and not r['cancelled'] else r['status']

def schedule_one():
    with db() as c:
        # Lock the tenant to serialize capacity reservation across scheduler replicas.
        t=c.execute("""SELECT t.* FROM tenants t WHERE EXISTS(SELECT 1 FROM runs r WHERE r.tenant=t.id AND r.status='QUEUED' AND r.available_at<=now() AND r.deadline>now())
          AND (SELECT count(*) FROM runs a WHERE a.tenant=t.id AND a.status IN ('DISPATCHED','RUNNING'))<t.concurrency ORDER BY t.virtual_finish,t.id FOR UPDATE SKIP LOCKED LIMIT 1""").fetchone()
        if not t:return False
        r=c.execute("SELECT * FROM runs WHERE tenant=%s AND status='QUEUED' AND available_at<=now() AND deadline>now() ORDER BY priority DESC,created,id FOR UPDATE SKIP LOCKED LIMIT 1",(t['id'],)).fetchone()
        if not r:return False
        gen=r['generation']+1
        c.execute("UPDATE runs SET status='DISPATCHED',generation=%s,lease_until=now()+(%s * interval '1 second'),updated=now() WHERE id=%s",(gen,LEASE,r['id']))
        c.execute('UPDATE tenants SET virtual_finish=virtual_finish+1.0/weight WHERE id=%s',(t['id'],))
        c.execute('INSERT INTO outbox(run_id,generation) VALUES(%s,%s)',(r['id'],gen)); event(c,r['id'],'dispatched',{'generation':gen})
        return True

def reap():
    with db() as c:
        rows=c.execute("""SELECT * FROM runs r WHERE
          (r.status='RUNNING' AND r.lease_until<clock_timestamp()) OR
          (r.status='DISPATCHED' AND (r.deadline<=clock_timestamp() OR (r.lease_until<clock_timestamp() AND EXISTS
            (SELECT 1 FROM outbox o WHERE o.run_id=r.id AND o.generation=r.generation AND o.delivered_at IS NOT NULL)))) OR
          (r.status='QUEUED' AND r.deadline<=clock_timestamp()) FOR UPDATE SKIP LOCKED LIMIT 100""").fetchall()
        for r in rows:
            if r['cancelled']: status='CANCELLED'
            elif r['deadline']<=datetime.now(timezone.utc): status='TIMED_OUT'
            elif r['status']=='RUNNING' and r['attempt']>=r['max_attempts']: status='FAILED'
            else: status='QUEUED'
            status=unresolved(c,r['id'],status)
            c.execute('UPDATE runs SET status=%s,lease_until=NULL,updated=now() WHERE id=%s',(status,r['id'])); event(c,r['id'],'recovered',{'status':status})
        return len(rows)

def broker():
    conn=pika.BlockingConnection(pika.URLParameters(QUEUE_URL)); channel=conn.channel(); channel.queue_declare(queue=QUEUE_NAME,durable=True); return conn,channel

def relay_one(ch):
    with db() as c:
        row=c.execute('SELECT * FROM outbox WHERE delivered_at IS NULL ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1').fetchone()
        if not row:return False
        run=c.execute('SELECT status,generation FROM runs WHERE id=%s FOR UPDATE',(row['run_id'],)).fetchone()
        if run and run['status']=='DISPATCHED' and run['generation']==row['generation']:
            ch.basic_publish(exchange='',routing_key=QUEUE_NAME,body=json.dumps({'id':row['run_id'],'generation':row['generation']}),properties=pika.BasicProperties(delivery_mode=2),mandatory=True)
            c.execute("UPDATE runs SET lease_until=clock_timestamp()+(%s * interval '1 second') WHERE id=%s",(LEASE,row['run_id']))
        c.execute('UPDATE outbox SET delivered_at=clock_timestamp() WHERE id=%s',(row['id'],)); return True

def claim(rid,generation):
    with db() as c:
        c.execute('SELECT id FROM runs WHERE id=%s FOR UPDATE',(rid,))
        row=c.execute("UPDATE runs SET status='RUNNING',attempt=attempt+1,lease_until=clock_timestamp()+(%s*interval '1 second'),updated=now() WHERE id=%s AND status='DISPATCHED' AND generation=%s AND lease_until>clock_timestamp() AND NOT cancelled RETURNING *",(LEASE,rid,generation)).fetchone()
        if row:event(c,rid,'claimed',{'generation':generation,'attempt':row['attempt'],'pid':os.getpid()})
        return row

def checkpoint(r,step,result=None):
    with db() as c:
        c.execute('SELECT id FROM runs WHERE id=%s FOR UPDATE',(r['id'],))
        current=c.execute("SELECT * FROM runs WHERE id=%s AND status='RUNNING' AND generation=%s AND lease_until>clock_timestamp()",(r['id'],r['generation'])).fetchone()
        if not current:return False
        if current['cancelled'] or current['deadline']<=datetime.now(timezone.utc):
            status=unresolved(c,r['id'],'CANCELLED' if current['cancelled'] else 'TIMED_OUT')
            c.execute('UPDATE runs SET status=%s,lease_until=NULL,updated=now() WHERE id=%s',(status,r['id'])); event(c,r['id'],status.lower()); return False
        status='SUCCEEDED' if result is not None else 'RUNNING'
        c.execute("UPDATE runs SET step=%s,status=%s,result=%s,lease_until=CASE WHEN %s='RUNNING' THEN now()+(%s*interval '1 second') ELSE NULL END,updated=now() WHERE id=%s",(step,status,Jsonb(result) if result is not None else None,status,LEASE,r['id']))
        if result is not None or step>current['step']: event(c,r['id'],'completed' if result is not None else 'checkpoint',{'step':step})
        return True

def fail(r,error):
    with db() as c:
        c.execute('SELECT id FROM runs WHERE id=%s FOR UPDATE',(r['id'],))
        cur=c.execute("SELECT * FROM runs WHERE id=%s AND status='RUNNING' AND generation=%s AND lease_until>clock_timestamp()",(r['id'],r['generation'])).fetchone()
        if not cur:return
        status='CANCELLED' if cur['cancelled'] else ('TIMED_OUT' if cur['deadline']<=datetime.now(timezone.utc) else ('FAILED' if cur['attempt']>=cur['max_attempts'] else 'QUEUED'))
        status=unresolved(c,r['id'],status); delay=min(30,.2*2**(cur['attempt']-1))*random.uniform(.8,1.2)
        c.execute("UPDATE runs SET status=%s,error=%s,available_at=now()+(%s*interval '1 second'),lease_until=NULL,updated=now() WHERE id=%s",(status,str(error)[:500],delay,r['id'])); event(c,r['id'],'attempt_failed',{'status':status})

def effect(r,i):
    key=r['id']+':step:'+str(i)
    with db() as c:
        c.execute('SELECT id FROM runs WHERE id=%s FOR UPDATE',(r['id'],))
        cur=c.execute("SELECT * FROM runs WHERE id=%s AND status='RUNNING' AND generation=%s AND lease_until>clock_timestamp()",(r['id'],r['generation'])).fetchone()
        if not cur or cur['cancelled'] or cur['deadline']<=datetime.now(timezone.utc):return False
        c.execute("INSERT INTO effects(run_id,operation_id,status) VALUES(%s,%s,'INTENT') ON CONFLICT DO NOTHING",(r['id'],key))
    headers={'Content-Type':'application/json',os.environ.get('PROVIDER_IDEMPOTENCY_HEADER','Idempotency-Key'):key}
    if os.environ.get('PROVIDER_BEARER_TOKEN'): headers['Authorization']='Bearer '+os.environ['PROVIDER_BEARER_TOKEN']
    path=os.environ.get('PROVIDER_EFFECT_PATH','/effects')
    if not path.startswith('/') or path.startswith('//'): raise ValueError('invalid provider path')
    req=urllib.request.Request(PROVIDER_URL.rstrip('/')+path,data=b'{"operation":"publish"}',headers=headers,method='POST')
    with urllib.request.urlopen(req,timeout=5) as response: result=json.load(response)
    if not isinstance(result,dict) or not isinstance(result.get('receipt'),str):raise ValueError('invalid provider response')
    with db() as c:
        c.execute('SELECT id FROM runs WHERE id=%s FOR UPDATE',(r['id'],))
        cur=c.execute("SELECT id FROM runs WHERE id=%s AND status='RUNNING' AND generation=%s AND lease_until>clock_timestamp()",(r['id'],r['generation'])).fetchone()
        if not cur:return False
        c.execute("UPDATE effects SET status='CONFIRMED',result=%s WHERE run_id=%s AND operation_id=%s",(Jsonb(result),r['id'],key))
    return True

def execute(r):
    try:
        steps=r['payload']['steps']
        for i in range(r['step'],len(steps)):
            step=steps[i]; end=time.monotonic()+step.get('duration_ms',0)/1000
            while time.monotonic()<end:
                if step['type']=='cpu':
                    until=min(end,time.monotonic()+.2)
                    while time.monotonic()<until:hashlib.sha256(b'synthetic').digest()
                else:time.sleep(min(.2,max(0,end-time.monotonic())))
                if not checkpoint(r,i):return
            if step['type']=='fake_api' and not effect(r,i):checkpoint(r,i); return
            if not checkpoint(r,i+1):return
        checkpoint(r,len(steps),{'summary':'Synthetic workflow completed','steps_completed':len(steps)})
    except Exception as exc:fail(r,exc)
