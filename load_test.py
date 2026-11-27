import argparse
import json
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
p=argparse.ArgumentParser(); p.add_argument('--url',default='http://127.0.0.1:8080'); p.add_argument('--token',default='demo-token'); p.add_argument('--count',type=int,default=1000); p.add_argument('--concurrency',type=int,default=20); p.add_argument('--timeout',type=int,default=120); args=p.parse_args()
headers={'Authorization':'Bearer '+args.token,'Content-Type':'application/json'}
def request(path, data=None, key=None):
    h=dict(headers)
    if key: h['Idempotency-Key']=key
    req=urllib.request.Request(args.url+path,data=json.dumps(data).encode() if data is not None else None,headers=h)
    with urllib.request.urlopen(req,timeout=30) as response: return json.load(response)
start=time.monotonic(); prefix=str(time.time_ns())
def submit(i):
    try: return request('/v1/runs',{'query':'load test '+str(i)},prefix+'-'+str(i))['run_id']
    except Exception as e: return e
with ThreadPoolExecutor(max_workers=args.concurrency) as pool: results=list(pool.map(submit,range(args.count)))
ids=[x for x in results if isinstance(x,str)]; errors=[str(x) for x in results if not isinstance(x,str)]; submitted=time.monotonic(); pending=set(ids); statuses={}
while pending and time.monotonic()-start<args.timeout:
    def poll(rid):
        try: return rid,request('/v1/runs/'+rid)['status']
        except Exception: return rid,None
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        for rid,status in pool.map(poll,list(pending)):
            if status in ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT','NEEDS_RECONCILIATION'): pending.remove(rid); statuses[status]=statuses.get(status,0)+1
    if pending: time.sleep(.2)
end=time.monotonic(); print(json.dumps({'requested':args.count,'accepted':len(ids),'submission_errors':len(errors),'sample_errors':errors[:3],'submission_seconds':round(submitted-start,2),'submission_per_second':round(len(ids)/max(.001,submitted-start),2),'elapsed_seconds':round(end-start,2),'terminal':statuses,'pending':len(pending)},indent=2))
if errors or pending or statuses.get('SUCCEEDED',0)!=args.count: raise SystemExit(1)
