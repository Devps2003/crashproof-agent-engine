"""Wall-clock, open-loop HTTP benchmark with an independent terminal-state audit."""
import argparse
import json
import os
import platform
import subprocess
import threading
import time
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

p=argparse.ArgumentParser();p.add_argument('--url',default='http://127.0.0.1:8080');p.add_argument('--token',default=os.getenv('BENCH_TOKEN','demo-token'));p.add_argument('--rate',type=float,default=12);p.add_argument('--duration',type=float,default=60);p.add_argument('--concurrency',type=int,default=40);p.add_argument('--drain-timeout',type=float,default=300);p.add_argument('--output',default='results/sustained.json');a=p.parse_args()
if a.rate<=0 or a.duration<=0 or a.concurrency<=0:p.error('rate, duration, concurrency must be positive')
raw=Path(a.output+'.jsonl');raw.parent.mkdir(parents=True,exist_ok=True); journal=raw.open('a',buffering=1)
base=a.url.rstrip('/');headers={'Authorization':'Bearer '+a.token,'Content-Type':'application/json'};run_id=uuid.uuid4().hex;lock=threading.Lock();ids=[];latencies=[];errors=[];dropped=0;semaphore=threading.BoundedSemaphore(a.concurrency)
def request(path,body=None,key=None):
    h=dict(headers)
    if key:h['Idempotency-Key']=key
    with urllib.request.urlopen(urllib.request.Request(base+path,data=json.dumps(body).encode() if body is not None else None,headers=h),timeout=30) as response:return json.load(response)
def send(i):
    start=time.monotonic()
    try:
        result=request('/v1/runs',{'query':'sustained synthetic '+str(i)},run_id+'-'+str(i))
        with lock:
            ids.append(result['run_id']);latencies.append((time.monotonic()-start)*1000)
            journal.write(json.dumps({'kind':'accepted','run_id':run_id,'id':result['run_id'],'iteration':i,'latency_ms':latencies[-1]})+'\n')
    except Exception as e:
        with lock:
            errors.append(str(e));journal.write(json.dumps({'kind':'error','run_id':run_id,'iteration':i,'error':str(e)})+'\n')
    finally:semaphore.release()
def percentile(xs,q):
    if not xs:return None
    xs=sorted(xs);return round(xs[min(len(xs)-1,int((len(xs)-1)*q))],2)
start=time.monotonic();target=int(a.rate*a.duration)
with ThreadPoolExecutor(max_workers=a.concurrency) as pool:
    for i in range(target):
        delay=start+i/a.rate-time.monotonic()
        if delay>0:time.sleep(delay)
        elif delay < -1/a.rate:
            dropped+=1;continue
        if not semaphore.acquire(blocking=False):dropped+=1;continue
        pool.submit(send,i)
        if i and i%max(1,int(a.rate*30))==0:
            with lock: print(json.dumps({'phase':'submitting','attempted':i+1,'accepted':len(ids),'errors':len(errors),'dropped':dropped}),flush=True)
journal.close()
submitted=time.monotonic();pending=set(ids);statuses={};deadline=time.monotonic()+a.drain_timeout
while pending and time.monotonic()<deadline:
    def poll(rid):
        try:return rid,request('/v1/runs/'+rid)['status']
        except Exception:return rid,None
    with ThreadPoolExecutor(max_workers=a.concurrency) as pool:
        for rid,status in pool.map(poll,list(pending)):
            if status in ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT','NEEDS_RECONCILIATION'):
                pending.remove(rid);statuses[status]=statuses.get(status,0)+1
    if pending:time.sleep(.25)
try:commit=subprocess.check_output(['git','rev-parse','HEAD'],stderr=subprocess.DEVNULL,text=True).strip()
except Exception:commit=None
report={'scenario':'sustained_http_synthetic','run_id':run_id,'target_rate_per_second':a.rate,'target_duration_seconds':a.duration,'target_iterations':target,'dropped_iterations':dropped,'accepted':len(ids),'submission_errors':len(errors),'sample_errors':errors[:5],'submission_elapsed_seconds':round(submitted-start,3),'total_elapsed_seconds':round(time.monotonic()-start,3),'api_latency_ms':{'p50':percentile(latencies,.5),'p95':percentile(latencies,.95),'p99':percentile(latencies,.99)},'terminal':statuses,'pending':len(pending),'machine':platform.platform(),'python':platform.python_version(),'git_commit':commit,'load_generator_shared_machine':'not automatically determined'}
out=Path(a.output);out.parent.mkdir(parents=True,exist_ok=True);out.write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
if dropped or errors or pending or statuses.get('SUCCEEDED',0)!=target:raise SystemExit(1)
