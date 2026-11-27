"""Exercise real PostgreSQL, RabbitMQ, processes and mock HTTP provider locally.
Requires DATABASE_URL to be a disposable database, and QUEUE_URL to reach RabbitMQ.
"""
import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from distributed import app

def port():
    with socket.socket() as s:s.bind(('127.0.0.1',0));return s.getsockname()[1]
def wait(fn,seconds=60):
    end=time.monotonic()+seconds
    while time.monotonic()<end:
        try:
            value=fn()
            if value:return value
        except (OSError,ValueError):pass
        time.sleep(.1)
    raise TimeoutError('integration wait timed out')
def req(url,data=None,headers=None):
    with urllib.request.urlopen(urllib.request.Request(url,data=json.dumps(data).encode() if data is not None else None,headers=headers or {}),timeout=5) as r:return json.load(r)

parser=argparse.ArgumentParser();parser.add_argument('--load',type=int,default=0);parser.add_argument('--sustained',type=float,default=0);args=parser.parse_args()
procs=[];start=time.monotonic()
with tempfile.TemporaryDirectory(prefix='crashproof-e2e-') as tmp:
    a,b=port(),port(); queue='crashproof.test.'+uuid.uuid4().hex
    env=os.environ.copy();env.update(QUEUE_NAME=queue,PROVIDER_DB=tmp+'/provider.db',PROVIDER_PORT=str(b),PROVIDER_URL=f'http://127.0.0.1:{b}',PROVIDER_DROP_FIRST_RESPONSE='1',PORT=str(a),LEASE_SECONDS='2')
    app.init();tid='e2e-'+uuid.uuid4().hex;app.tenant(tid,'token-'+tid,4)
    def spawn(args):
        p=subprocess.Popen([sys.executable,*args],cwd=ROOT,env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL);procs.append(p);return p
    try:
        spawn(['-m','platform_app.provider']);spawn(['-m','distributed','api']);spawn(['-m','distributed','scheduler']);spawn(['-m','distributed','reaper']);spawn(['-m','distributed','relay'])
        workers=[spawn(['-m','distributed','worker']) for _ in range(4)]
        base=f'http://127.0.0.1:{a}';wait(lambda:req(base+'/health'));wait(lambda:req(f'http://127.0.0.1:{b}/health'))
        headers={'Authorization':'Bearer token-'+tid,'Idempotency-Key':str(uuid.uuid4()),'Content-Type':'application/json'}
        rid=req(base+'/v1/runs',{'query':'crash recovery','timeout_seconds':120,'max_attempts':5,'steps':[{'type':'sleep','duration_ms':100},{'type':'sleep','duration_ms':5000},{'type':'fake_api'}]},headers)['run_id']
        def claimed_checkpoint():
            with app.db() as c:
                run=c.execute('SELECT status,step FROM runs WHERE id=%s',(rid,)).fetchone()
                if run['status']=='RUNNING' and run['step']==1:
                    return c.execute("SELECT detail FROM events WHERE run_id=%s AND kind='claimed' ORDER BY id DESC LIMIT 1",(rid,)).fetchone()['detail']['pid']
        pid=wait(claimed_checkpoint);victim=next(p for p in workers if p.pid==pid);victim.kill();victim.wait();workers.append(spawn(['-m','distributed','worker']))
        def complete():
            run=req(base+'/v1/runs/'+rid,headers=headers)
            return run if run['status'] in ('SUCCEEDED','FAILED','TIMED_OUT','NEEDS_RECONCILIATION') else None
        outcome=wait(complete,90)
        if outcome['status']!='SUCCEEDED':raise AssertionError(outcome)
        events=req(base+'/v1/runs/'+rid+'/events',headers=headers)['events'];effects=req(base+'/v1/runs/'+rid+'/effects',headers=headers)['effects']
        kinds=[e['kind'] for e in events]
        if 'recovered' not in kinds or sum(k=='claimed' for k in kinds)<2 or len(effects)!=1 or effects[0]['status']!='CONFIRMED':raise AssertionError('recovery audit failed')
        import sqlite3
        with sqlite3.connect(tmp+'/provider.db') as c:n=c.execute('SELECT count(*) FROM operations').fetchone()[0]
        if n!=1:raise AssertionError('provider effect duplicated')
        load=None
        if args.load:
            run=subprocess.run([sys.executable,'load_test.py','--url',base,'--token','token-'+tid,'--count',str(args.load),'--concurrency','10','--timeout','180'],cwd=ROOT,env=env,capture_output=True,text=True,check=True)
            load=json.loads(run.stdout)
        sustained=None
        if args.sustained:
            run=subprocess.run([sys.executable,'benchmarks/sustained.py','--url',base,'--token','token-'+tid,'--rate','2','--duration',str(args.sustained),'--drain-timeout','60','--output','results/sustained-smoke.json'],cwd=ROOT,env=env,capture_output=True,text=True,check=True)
            sustained=json.loads(run.stdout)
        result={'load':load,'sustained':sustained,'scenario':'postgres_rabbit_worker_crash_and_lost_provider_response','status':outcome['status'],'attempt':outcome['attempt'],'provider_effects':n,'recovered':kinds.count('recovered'),'claims':kinds.count('claimed'),'elapsed_seconds':round(time.monotonic()-start,3),'events':events}
        target=ROOT/'results'/'distributed-e2e.json';target.write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result,indent=2))
    finally:
        for p in procs:
            if p.poll() is None:p.terminate()
        for p in procs:
            try:p.wait(timeout=5)
            except subprocess.TimeoutExpired:p.kill();p.wait()
        try:
            conn,ch=app.broker();ch.queue_delete(queue=queue);conn.close()
        except Exception:pass
