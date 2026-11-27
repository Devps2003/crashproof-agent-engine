"""Measure PostgreSQL scheduler dispatch order against FIFO; use an empty disposable DB."""
import argparse
import hashlib
import json
import platform
import sys
import time
import uuid
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from psycopg.types.json import Jsonb
from distributed import app
p=argparse.ArgumentParser();p.add_argument('--tenants',type=int,default=10000);p.add_argument('--noisy-backlog',type=int,default=1000);p.add_argument('--dispatches',type=int,default=1000);p.add_argument('--output',default='results/fairness.json');a=p.parse_args()
if min(a.tenants,a.noisy_backlog,a.dispatches)<1:p.error('all arguments must be positive')
app.init();start=time.monotonic()
with app.db() as c:
    if c.execute('SELECT count(*) AS n FROM tenants').fetchone()['n']:raise SystemExit('Use an empty disposable database; this benchmark requires exclusive ownership.')
    with c.cursor() as cur:
        cur.executemany('INSERT INTO tenants(id,token_hash,concurrency,weight) VALUES(%s,%s,%s,1)', [('noisy',hashlib.sha256(b'noisy').hexdigest(),a.noisy_backlog)]+[(f't{i:06}',hashlib.sha256(f't{i}'.encode()).hexdigest(),1) for i in range(a.tenants)])
        rows=[]
        for i in range(a.noisy_backlog+a.tenants):
            tid='noisy' if i<a.noisy_backlog else f't{i-a.noisy_backlog:06}'
            rows.append(('run_'+uuid.uuid4().hex,tid,str(i),hashlib.sha256(str(i).encode()).hexdigest(),Jsonb({'query':'fairness','steps':[{'type':'sleep'}]})))
        cur.executemany("INSERT INTO runs(id,tenant,idem,request_hash,payload,status,deadline,created) VALUES(%s,%s,%s,%s,%s,'QUEUED',now()+interval '30 minutes',now()+((%s::bigint)*interval '1 microsecond'))",[r+(i,) for i,r in enumerate(rows)])
seeded=time.monotonic();dispatched=0
for _ in range(min(a.dispatches,len(rows))):
    if not app.schedule_one():break
    dispatched+=1
with app.db() as c:
    counts={row['tenant']:row['n'] for row in c.execute("SELECT tenant,count(*) AS n FROM runs WHERE status='DISPATCHED' GROUP BY tenant")}
small=sum(value for key,value in counts.items() if key!='noisy');fifo_small=max(0,dispatched-a.noisy_backlog)
report={'scenario':'postgres_weighted_vs_fifo_dispatch_order','tenants':a.tenants,'noisy_backlog':a.noisy_backlog,'dispatches':dispatched,'weighted_small_tenant_dispatches':small,'fifo_small_tenant_dispatches_from_arrival_order':fifo_small,'seed_seconds':round(seeded-start,3),'scheduler_seconds':round(time.monotonic()-seeded,3),'hardware':platform.platform(),'notes':'Synthetic equal-cost dispatch order only; FIFO is calculated from the inserted arrival order, not a second engine. No worker execution, latency percentile, or production fairness claim.'}
out=Path(a.output);out.parent.mkdir(parents=True,exist_ok=True);out.write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
