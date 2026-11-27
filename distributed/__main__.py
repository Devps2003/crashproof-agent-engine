import argparse
import json
import os
import time
import threading
from datetime import date,datetime
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from urllib.parse import urlparse
from . import app

def serial(value):
    if isinstance(value,(datetime,date)):return value.isoformat()
    raise TypeError(type(value).__name__)

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args): pass
    def send(self,status,data,headers=None):
        raw=json.dumps(data,default=serial).encode(); self.send_response(status); self.send_header('Content-Type','application/json'); self.send_header('Content-Length',str(len(raw))); self.send_header('Cache-Control','no-store')
        for k,v in (headers or {}).items(): self.send_header(k,v)
        self.end_headers(); self.wfile.write(raw)
    def handle_request(self):
        path=urlparse(self.path).path
        if path=='/health':
            with app.db() as c:c.execute('SELECT 1')
            return self.send(200,{'status':'ok'})
        if path=='/metrics':
            with app.db() as c:
                statuses=c.execute('SELECT status,count(*) AS n FROM runs GROUP BY status').fetchall(); events=c.execute('SELECT kind,count(*) AS n FROM events GROUP BY kind').fetchall(); age=c.execute("SELECT COALESCE(EXTRACT(EPOCH FROM clock_timestamp()-min(created)),0) AS n FROM runs WHERE status='QUEUED'").fetchone()['n']
            lines=['# HELP crashproof_runs Runs by status','# TYPE crashproof_runs gauge']+['crashproof_runs{status="%s"} %d'%(x['status'],x['n']) for x in statuses]+['# HELP crashproof_events_total Recorded events','# TYPE crashproof_events_total counter']+['crashproof_events_total{kind="%s"} %d'%(x['kind'],x['n']) for x in events]
            lines += ['# HELP crashproof_oldest_queue_age_seconds Age of oldest queued run', '# TYPE crashproof_oldest_queue_age_seconds gauge', 'crashproof_oldest_queue_age_seconds '+str(age)]
            data=('\n'.join(lines)+'\n').encode(); self.send_response(200);self.send_header('Content-Type','text/plain; version=0.0.4');self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data);return
        header=self.headers.get('Authorization',''); tid=app.authenticate(header[7:]) if header.startswith('Bearer ') else None
        if not tid:return self.send(401,{'error':'unauthorized'})
        parts=path.strip('/').split('/')
        if parts==['v1','runs'] and self.command=='POST':
            try:
                length=int(self.headers.get('Content-Length','0'))
                if not 1<=length<=16384:return self.send(413,{'error':'invalid body size'})
                data=json.loads(self.rfile.read(length)); rid,created=app.submit(tid,self.headers.get('Idempotency-Key'),data)
                return self.send(202 if created else 200,{'run_id':rid,'status_url':'/v1/runs/'+rid},{'Location':'/v1/runs/'+rid})
            except (ValueError,TypeError) as e:return self.send(400,{'error':str(e)})
            except app.RateLimited as e:return self.send(429,{'error':str(e)},{'Retry-After':'1'})
            except OverflowError as e:return self.send(503,{'error':str(e)},{'Retry-After':'1'})
        if parts==['v1','runs'] and self.command=='GET':
            with app.db() as c:rows=c.execute('SELECT id,status,step,attempt,created,updated FROM runs WHERE tenant=%s ORDER BY created DESC LIMIT 100',(tid,)).fetchall()
            return self.send(200,{'runs':rows})
        if len(parts)>=3 and parts[:2]==['v1','runs']:
            rid=parts[2]
            with app.db() as c:r=c.execute('SELECT id,tenant,status,step,attempt,priority,cancelled,result,error,created,updated,deadline FROM runs WHERE tenant=%s AND id=%s',(tid,rid)).fetchone()
            if not r:return self.send(404,{'error':'not found'})
            if len(parts)==3 and self.command=='GET':return self.send(200,r)
            if len(parts)==4 and parts[3]=='cancel' and self.command=='POST':return self.send(202,{'run_id':rid,'status':app.cancel(tid,rid)})
            if len(parts)==4 and parts[3]=='result' and self.command=='GET':return self.send(200,{'result':r['result']}) if r['status']=='SUCCEEDED' else self.send(409,{'error':'result unavailable','status':r['status']})
            if len(parts)==4 and parts[3] in ('events','effects') and self.command=='GET':
                with app.db() as c:
                    if parts[3]=='events':rows=c.execute('SELECT id,created,kind,detail FROM events WHERE run_id=%s ORDER BY id LIMIT 1000',(rid,)).fetchall()
                    else:rows=c.execute('SELECT operation_id,status,result FROM effects WHERE run_id=%s ORDER BY operation_id',(rid,)).fetchall()
                return self.send(200,{parts[3]:rows})
        return self.send(404,{'error':'not found'})
    def do_GET(self):self.handle_request()
    def do_POST(self):self.handle_request()

def loop(fn,delay=.1):
    while True:
        try:
            if not fn():time.sleep(delay)
        except Exception as e:print(type(e).__name__,str(e),flush=True);time.sleep(1)

def relay():
    while True:
        conn=None
        try:
            conn,ch=app.broker(); ch.confirm_delivery()
            while True:
                if not app.relay_one(ch):conn.process_data_events(time_limit=.1)
        except Exception as e:print('relay:',e,flush=True);time.sleep(1)
        finally:
            if conn and conn.is_open:conn.close()

def worker():
    while True:
        conn=None
        try:
            conn,ch=app.broker();ch.basic_qos(prefetch_count=1)
            while True:
                method,properties,body=ch.basic_get(queue=app.QUEUE_NAME,auto_ack=False)
                if method is None:
                    conn.process_data_events(time_limit=.2);continue
                try:
                    message=json.loads(body);r=app.claim(message['id'],message['generation'])
                except (ValueError,KeyError,TypeError):
                    ch.basic_ack(method.delivery_tag);continue
                except Exception:
                    ch.basic_nack(method.delivery_tag,requeue=True);raise
                ch.basic_ack(method.delivery_tag)
                if r:
                    task=threading.Thread(target=app.execute,args=(r,),daemon=True);task.start()
                    try:
                        while task.is_alive():conn.process_data_events(time_limit=.2)
                    finally:task.join()
        except Exception as e:print('worker:',e,flush=True);time.sleep(1)
        finally:
            if conn and conn.is_open:conn.close()

p=argparse.ArgumentParser();sub=p.add_subparsers(dest='cmd',required=True)
for command in ('init','api','scheduler','reaper','relay','worker'):sub.add_parser(command)
t=sub.add_parser('tenant');t.add_argument('id');t.add_argument('token');t.add_argument('--concurrency',type=int,default=4);t.add_argument('--weight',type=int,default=1)
a=p.parse_args()
if a.cmd=='init':app.init()
elif a.cmd=='tenant':app.tenant(a.id,a.token,a.concurrency,a.weight)
elif a.cmd=='api':ThreadingHTTPServer((os.getenv('HOST','127.0.0.1'),int(os.getenv('PORT','8080'))),Handler).serve_forever()
elif a.cmd=='scheduler':loop(app.schedule_one)
elif a.cmd=='reaper':loop(app.reap,.25)
elif a.cmd=='relay':relay()
else:worker()
