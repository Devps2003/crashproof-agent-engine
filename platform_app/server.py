import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse
from . import core

class Handler(BaseHTTPRequestHandler):
    server_version='AgentDemo/1.0'
    def log_message(self, *args):
        if os.environ.get('ACCESS_LOG')=='1': super().log_message(*args)
    def send(self,status,data,headers=None):
        raw=json.dumps(data).encode(); self.send_response(status)
        self.send_header('Content-Type','application/json'); self.send_header('Content-Length',str(len(raw))); self.send_header('Cache-Control','no-store')
        for k,v in (headers or {}).items(): self.send_header(k,v)
        self.end_headers(); self.wfile.write(raw)
    def handle_request(self):
        path=urlparse(self.path).path
        if path=='/health' and self.command=='GET': return self.send(200,{'status':'ok'})
        if path=='/metrics' and self.command=='GET':
            with core.connect() as c:
                statuses=c.execute('SELECT status,count(*) FROM runs GROUP BY status').fetchall()
                events=c.execute('SELECT kind,count(*) FROM events GROUP BY kind').fetchall()
                oldest=c.execute("SELECT min(created) FROM runs WHERE status='QUEUED'").fetchone()[0]
            lines=['# HELP crashproof_runs Number of runs by state', '# TYPE crashproof_runs gauge']
            lines += ['crashproof_runs{status="%s"} %d' % (r[0],r[1]) for r in statuses]
            lines += ['# HELP crashproof_events_total Recorded execution events', '# TYPE crashproof_events_total counter']
            lines += ['crashproof_events_total{kind="%s"} %d' % (r[0],r[1]) for r in events]
            lines += ['# HELP crashproof_oldest_queue_age_seconds Age of oldest queued run', '# TYPE crashproof_oldest_queue_age_seconds gauge', 'crashproof_oldest_queue_age_seconds %s' % (max(0,time.time()-oldest) if oldest else 0)]
            raw=('\n'.join(lines)+'\n').encode(); self.send_response(200); self.send_header('Content-Type','text/plain; version=0.0.4'); self.send_header('Content-Length',str(len(raw))); self.end_headers(); self.wfile.write(raw); return
        auth=self.headers.get('Authorization','')
        tenant=core.authenticate(auth[7:]) if auth.startswith('Bearer ') else None
        if not tenant: return self.send(401,{'error':'unauthorized'})
        parts=path.strip('/').split('/')
        if parts==['v1','runs'] and self.command=='POST':
            try:
                length=int(self.headers.get('Content-Length','0'))
                if length<1 or length>16384: return self.send(413,{'error':'body must be 1–16384 bytes'})
                data=json.loads(self.rfile.read(length)); rid,created=core.submit(tenant,self.headers.get('Idempotency-Key'),data)
                return self.send(202 if created else 200,{'run_id':rid,'status_url':'/v1/runs/'+rid},{'Location':'/v1/runs/'+rid})
            except (ValueError,TypeError) as e: return self.send(400,{'error':str(e)})
            except OverflowError as e: return self.send(503,{'error':str(e)},{'Retry-After':'1'})
        if parts==['v1','runs'] and self.command=='GET':
            with core.connect() as c:
                rows=c.execute('SELECT id,status,step,attempt,created,updated FROM runs WHERE tenant=? ORDER BY created DESC LIMIT 100',(tenant,)).fetchall()
            return self.send(200,{'runs':[dict(row) for row in rows]})
        if len(parts)>=3 and parts[:2]==['v1','runs']:
            rid=parts[2]; run=core.get_run(tenant,rid)
            if not run: return self.send(404,{'error':'not found'})
            if len(parts)==3 and self.command=='GET': return self.send(200,run)
            if len(parts)==4 and parts[3]=='result' and self.command=='GET':
                if run['status']!='SUCCEEDED': return self.send(409,{'error':'result is not available','status':run['status']})
                return self.send(200,{'result':run['result']})
            if len(parts)==4 and parts[3]=='effects' and self.command=='GET':
                with core.connect() as c: effects=[dict(x) for x in c.execute('SELECT effect_key,status,result FROM effects WHERE run_id=? ORDER BY effect_key',(rid,))]
                return self.send(200,{'effects':effects})
            if len(parts)==4 and parts[3]=='cancel' and self.command=='POST':
                core.cancel(tenant,rid); return self.send(202,{'run_id':rid,'status':core.get_run(tenant,rid)['status']})
            if len(parts)==4 and parts[3]=='events' and self.command=='GET':
                with core.connect() as c: events=[dict(x) for x in c.execute('SELECT id,at,kind,detail FROM events WHERE run_id=? ORDER BY id LIMIT 1000',(rid,))]
                return self.send(200,{'events':events})
        return self.send(404,{'error':'not found'})
    def do_GET(self): self.handle_request()
    def do_POST(self): self.handle_request()

def worker():
    while True:
        try:
            r=core.claim()
            if r: core.execute(r)
            else: time.sleep(.1)
        except Exception as e:
            print('worker error:',e,flush=True); time.sleep(.5)

def main():
    core.init()
    for _ in range(int(os.environ.get('WORKERS','4'))): threading.Thread(target=worker,daemon=True).start()
    host=os.environ.get('HOST','127.0.0.1'); port=int(os.environ.get('PORT','8080'))
    print(f'Listening on http://{host}:{port}',flush=True)
    ThreadingHTTPServer((host,port),Handler).serve_forever()
if __name__=='__main__': main()
