import hashlib
import json
import os
import random
import sqlite3
import time
import uuid
import urllib.request

DB = os.environ.get('PLATFORM_DB', 'platform.db')
LEASE = float(os.environ.get('LEASE_SECONDS', '10'))
MAX_QUEUE = int(os.environ.get('MAX_QUEUE', '10000'))

def connect():
    c = sqlite3.connect(DB, timeout=30, isolation_level=None)
    c.row_factory = sqlite3.Row
    c.execute('PRAGMA busy_timeout=30000')
    c.execute('PRAGMA foreign_keys=ON')
    return c

def init():
    with connect() as c:
        c.executescript('''
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS tenants(id TEXT PRIMARY KEY, token_hash TEXT UNIQUE NOT NULL, concurrency INTEGER NOT NULL DEFAULT 2, last_served REAL NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY, tenant TEXT NOT NULL REFERENCES tenants(id), idem TEXT NOT NULL, request_hash TEXT NOT NULL, input TEXT NOT NULL, priority INTEGER NOT NULL, status TEXT NOT NULL, step INTEGER NOT NULL DEFAULT 0, attempt INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL, generation INTEGER NOT NULL DEFAULT 0, lease_until REAL, available_at REAL NOT NULL, deadline REAL NOT NULL, cancelled INTEGER NOT NULL DEFAULT 0, result TEXT, error TEXT, created REAL NOT NULL, updated REAL NOT NULL, UNIQUE(tenant,idem));
        CREATE INDEX IF NOT EXISTS runnable ON runs(status,available_at,tenant,priority,created);
        CREATE INDEX IF NOT EXISTS leases ON runs(status,lease_until);
        CREATE INDEX IF NOT EXISTS tenant_running ON runs(tenant,status);
        CREATE INDEX IF NOT EXISTS tenant_queue ON runs(tenant,status,priority DESC,created);
        CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL, at REAL NOT NULL, kind TEXT NOT NULL, detail TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS events_run ON events(run_id,id);
        CREATE TABLE IF NOT EXISTS effects(run_id TEXT NOT NULL, effect_key TEXT NOT NULL, status TEXT NOT NULL, result TEXT, PRIMARY KEY(run_id,effect_key));
        CREATE TABLE IF NOT EXISTS provider_effects(effect_key TEXT PRIMARY KEY, result TEXT NOT NULL);
        ''')

def event(c, run, kind, detail=''):
    c.execute('INSERT INTO events(run_id,at,kind,detail) VALUES(?,?,?,?)',(run,time.time(),kind,detail))

def provision(tenant, token, concurrency=2):
    if not tenant or not token or not 1 <= concurrency <= 1000: raise ValueError('invalid tenant configuration')
    with connect() as c:
        c.execute('INSERT INTO tenants(id,token_hash,concurrency) VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET token_hash=excluded.token_hash,concurrency=excluded.concurrency',(tenant,hashlib.sha256(token.encode()).hexdigest(),concurrency))

def authenticate(token):
    with connect() as c:
        r=c.execute('SELECT id FROM tenants WHERE token_hash=?',(hashlib.sha256(token.encode()).hexdigest(),)).fetchone()
        return r['id'] if r else None

def submit(tenant, idem, data):
    if not isinstance(idem,str) or not 1 <= len(idem) <= 128: raise ValueError('Idempotency-Key must be 1–128 characters')
    if not isinstance(data,dict): raise ValueError('body must be an object')
    allowed={'query','priority','timeout_seconds','max_attempts','mock_delay_ms','fail_attempts','steps'}
    if set(data)-allowed: raise ValueError('unknown fields')
    query=data.get('query','')
    if not isinstance(query,str) or not 1 <= len(query) <= 2000: raise ValueError('query must be 1–2000 characters')
    def integer(name,default,low,high):
        v=data.get(name,default)
        if type(v) is not int or not low <= v <= high: raise ValueError('invalid '+name)
        return v
    priority=integer('priority',0,0,2); timeout=integer('timeout_seconds',1800,1,1800); attempts=integer('max_attempts',3,1,10)
    integer('mock_delay_ms',0,0,5000); integer('fail_attempts',0,0,10)
    steps=data.get('steps')
    if steps is not None:
        if not isinstance(steps,list) or not 1<=len(steps)<=20: raise ValueError('steps must contain 1–20 steps')
        for step in steps:
            if not isinstance(step,dict) or set(step)-{'type','duration_ms'} or step.get('type') not in ('sleep','cpu','fake_api'):
                raise ValueError('invalid step')
            duration=step.get('duration_ms',0)
            if type(duration) is not int or not 0<=duration<=1800000: raise ValueError('invalid step duration_ms')
    payload=json.dumps(data,sort_keys=True,separators=(',',':')); digest=hashlib.sha256(payload.encode()).hexdigest(); now=time.time()
    with connect() as c:
        c.execute('BEGIN IMMEDIATE')
        old=c.execute('SELECT id,request_hash FROM runs WHERE tenant=? AND idem=?',(tenant,idem)).fetchone()
        if old:
            c.commit()
            if old['request_hash'] != digest: raise ValueError('idempotency key already used with different input')
            return old['id'],False
        if c.execute("SELECT count(*) FROM runs WHERE status IN ('QUEUED','RUNNING')").fetchone()[0] >= MAX_QUEUE:
            c.rollback(); raise OverflowError('queue capacity reached')
        rid='run_'+uuid.uuid4().hex
        c.execute('INSERT INTO runs(id,tenant,idem,request_hash,input,priority,status,max_attempts,available_at,deadline,created,updated) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',(rid,tenant,idem,digest,payload,priority,'QUEUED',attempts,now,now+timeout,now,now))
        event(c,rid,'accepted'); c.commit(); return rid,True

def get_run(tenant,rid):
    with connect() as c:
        r=c.execute('SELECT id,tenant,status,step,attempt,priority,cancelled,result,error,created,updated,deadline FROM runs WHERE tenant=? AND id=?',(tenant,rid)).fetchone()
        if not r: return None
        d=dict(r)
        if d['result']: d['result']=json.loads(d['result'])
        return d

def terminal_with_effect_check(c, rid, status):
    # An intent without confirmation may already have reached an external provider.
    if status in ('FAILED','CANCELLED','TIMED_OUT') and c.execute("SELECT 1 FROM effects WHERE run_id=? AND status='INTENT' LIMIT 1",(rid,)).fetchone():
        return 'NEEDS_RECONCILIATION'
    return status

def cancel(tenant,rid):
    now=time.time()
    with connect() as c:
        c.execute('BEGIN IMMEDIATE')
        r=c.execute('SELECT status,cancelled FROM runs WHERE tenant=? AND id=?',(tenant,rid)).fetchone()
        if not r: c.commit(); return None
        if r['status'] in ('QUEUED','RUNNING') and not r['cancelled']:
            status=terminal_with_effect_check(c,rid,'CANCELLED') if r['status']=='QUEUED' else 'RUNNING'
            c.execute('UPDATE runs SET cancelled=1,status=?,updated=? WHERE id=?',(status,now,rid)); event(c,rid,'cancellation_requested')
        c.commit(); return True

def claim():
    with connect() as c:
        c.execute('BEGIN IMMEDIATE')
        now=time.time()
        # Expired leases become discoverable; a generation change fences the old owner.
        expired=c.execute("SELECT id,attempt,max_attempts,cancelled,deadline FROM runs WHERE status='RUNNING' AND lease_until<?",(now,)).fetchall()
        for r in expired:
            status='CANCELLED' if r['cancelled'] else ('TIMED_OUT' if r['deadline']<=now else ('FAILED' if r['attempt']>=r['max_attempts'] else 'QUEUED'))
            status=terminal_with_effect_check(c,r['id'],status)
            c.execute('UPDATE runs SET status=?,lease_until=NULL,updated=?,error=? WHERE id=?',(status,now,'lease expired' if status in ('FAILED','NEEDS_RECONCILIATION') else None,r['id'])); event(c,r['id'],'lease_expired',status)
        timed=c.execute("SELECT id FROM runs WHERE status='QUEUED' AND deadline<=?",(now,)).fetchall()
        for r in timed:
            status=terminal_with_effect_check(c,r['id'],'TIMED_OUT')
            c.execute('UPDATE runs SET status=?,updated=? WHERE id=?',(status,now,r['id'])); event(c,r['id'],status.lower())
        # Least recently served eligible tenant, then priority within that tenant.
        tenant=c.execute("""SELECT t.id FROM tenants t
          WHERE (SELECT count(*) FROM runs x WHERE x.tenant=t.id AND x.status='RUNNING') < t.concurrency
          AND EXISTS (SELECT 1 FROM runs q WHERE q.tenant=t.id AND q.status='QUEUED' AND q.available_at<=? AND q.deadline>?)
          ORDER BY t.last_served,t.id LIMIT 1""",(now,now)).fetchone()
        r = c.execute("""SELECT * FROM runs WHERE tenant=? AND status='QUEUED' AND available_at<=? AND deadline>?
          ORDER BY priority DESC,created,id LIMIT 1""",(tenant['id'],now,now)).fetchone() if tenant else None
        if not r: c.commit(); return None
        c.execute("UPDATE runs SET status='RUNNING',generation=generation+1,attempt=attempt+1,lease_until=?,updated=? WHERE id=?",(now+LEASE,now,r['id']))
        c.execute('UPDATE tenants SET last_served=? WHERE id=?',(now,r['tenant'])); event(c,r['id'],'claimed',json.dumps({'generation':r['generation']+1,'pid':os.getpid()})); c.commit()
        d=dict(r); d['generation']+=1; d['attempt']+=1; return d

def owned(c,r):
    return c.execute("SELECT * FROM runs WHERE id=? AND status='RUNNING' AND generation=? AND lease_until>?",(r['id'],r['generation'],time.time())).fetchone()

def checkpoint(r, step, result=None):
    with connect() as c:
        c.execute('BEGIN IMMEDIATE'); now=time.time(); current=owned(c,r)
        if not current: c.rollback(); return False
        if current['cancelled'] or current['deadline']<=now:
            status=terminal_with_effect_check(c,r['id'],'CANCELLED' if current['cancelled'] else 'TIMED_OUT')
            c.execute('UPDATE runs SET status=?,lease_until=NULL,updated=? WHERE id=?',(status,now,r['id'])); event(c,r['id'],status.lower()); c.commit(); return False
        status='SUCCEEDED' if result is not None else 'RUNNING'
        c.execute('UPDATE runs SET step=?,status=?,result=?,lease_until=?,updated=? WHERE id=?',(step,status,json.dumps(result) if result is not None else None,None if result is not None else now+LEASE,now,r['id']))
        event(c,r['id'],'completed' if result is not None else 'checkpoint',str(step)); c.commit(); return True

def fail(r, error):
    with connect() as c:
        c.execute('BEGIN IMMEDIATE'); now=time.time(); current=owned(c,r)
        if not current: c.rollback(); return
        status='CANCELLED' if current['cancelled'] else ('TIMED_OUT' if current['deadline']<=now else ('FAILED' if current['attempt']>=current['max_attempts'] else 'QUEUED'))
        status=terminal_with_effect_check(c,r['id'],status)
        delay=min(30, 0.2*2**(current['attempt']-1))*random.uniform(.8,1.2)
        c.execute('UPDATE runs SET status=?,error=?,available_at=?,lease_until=NULL,updated=? WHERE id=?',(status,str(error)[:500],now+delay,now,r['id'])); event(c,r['id'],'attempt_failed',status); c.commit()

def call_provider(key, result):
    url=os.environ.get('PROVIDER_URL')
    if not url:
        with connect() as c:
            c.execute('INSERT OR IGNORE INTO provider_effects VALUES(?,?)',(key,result))
        return result
    request=urllib.request.Request(url.rstrip('/')+'/effects',data=json.dumps({'operation':'publish'}).encode(),headers={'Content-Type':'application/json','Idempotency-Key':key},method='POST')
    with urllib.request.urlopen(request,timeout=5) as response:
        data=json.load(response)
    if not isinstance(data,dict) or not isinstance(data.get('receipt'),str): raise ValueError('invalid provider response')
    return json.dumps(data)

def execute_steps(r, data):
    rid=r['id']
    for i in range(r['step'],len(data['steps'])):
        step=data['steps'][i]; end=time.monotonic()+step.get('duration_ms',0)/1000
        while time.monotonic()<end:
            remaining=end-time.monotonic()
            if step['type']=='cpu':
                until=min(end,time.monotonic()+0.1)
                while time.monotonic()<until: hashlib.sha256(b'synthetic cpu work').digest()
            else: time.sleep(min(.2,max(0,remaining)))
            if not checkpoint(r,i): return
        if step['type']=='fake_api':
            key=rid+':step:'+str(i); result=json.dumps({'receipt':'mock_'+hashlib.sha256(key.encode()).hexdigest()[:16]})
            with connect() as c:
                c.execute('BEGIN IMMEDIATE'); current=owned(c,r)
                if not current or current['cancelled'] or current['deadline']<=time.time(): c.rollback(); checkpoint(r,i); return
                c.execute("INSERT OR IGNORE INTO effects VALUES(?,?,'INTENT',NULL)",(rid,key)); c.commit()
            result=call_provider(key,result)
            with connect() as c:
                c.execute('BEGIN IMMEDIATE')
                if not owned(c,r): c.rollback(); return
                c.execute("UPDATE effects SET status='CONFIRMED',result=? WHERE run_id=? AND effect_key=?",(result,rid,key)); c.commit()
        if not checkpoint(r,i+1): return
    checkpoint(r,len(data['steps']),{'summary':'Synthetic workflow completed for: '+data['query'],'steps_completed':len(data['steps'])})

def execute(r):
    data=json.loads(r['input']); rid=r['id']
    try:
        if r['attempt']<=data.get('fail_attempts',0): raise RuntimeError('simulated transient provider failure')
        if 'steps' in data:
            execute_steps(r,data); return
        if r['step']<1:
            # Interruptible simulated I/O; refresh ownership and honor cancellation.
            end=time.time()+data.get('mock_delay_ms',0)/1000
            while time.time()<end:
                time.sleep(min(.2,max(0,end-time.time())))
                if not checkpoint(r,0): return
            if not checkpoint(r,1): return
            if os.environ.get('HOLD_AFTER_CHECKPOINT') == '1': time.sleep(60)
        if r['step']<2:
            # Mock provider implements durable idempotency, independently of the effect ledger.
            key=rid+':publish'; result=json.dumps({'receipt':'mock_'+hashlib.sha256(key.encode()).hexdigest()[:16]})
            with connect() as c:
                c.execute('BEGIN IMMEDIATE'); current=owned(c,r)
                if not current or current['cancelled'] or current['deadline']<=time.time(): c.rollback(); checkpoint(r,1); return
                c.execute("INSERT OR IGNORE INTO effects VALUES(?,?,'INTENT',NULL)",(rid,key)); c.commit()
            result=call_provider(key,result)
            if os.environ.get('FAULT_AFTER_PROVIDER_COMMIT') == '1' and r['attempt'] == 1:
                os._exit(86)
            with connect() as c:
                c.execute('BEGIN IMMEDIATE'); current=owned(c,r)
                if not current: c.rollback(); return
                c.execute("UPDATE effects SET status='CONFIRMED',result=? WHERE run_id=? AND effect_key=?",(result,rid,key)); c.commit()
            if not checkpoint(r,2): return
        checkpoint(r,3,{'summary':'Mock research completed for: '+data['query'],'effect_key':rid+':publish'})
    except Exception as e: fail(r,e)
