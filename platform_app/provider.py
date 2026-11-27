"""Independent, durable idempotent mock provider; local demonstrations only."""
import hashlib
import json
import os
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DB=os.environ.get('PROVIDER_DB','provider.db')
def connect():
    c=sqlite3.connect(DB,timeout=30); c.execute('PRAGMA busy_timeout=30000'); return c

def init():
    with connect() as c:
        c.execute('PRAGMA journal_mode=WAL')
        c.execute('CREATE TABLE IF NOT EXISTS operations (id TEXT PRIMARY KEY, request_hash TEXT NOT NULL, response TEXT NOT NULL)')

def apply(key,payload):
    digest=hashlib.sha256(json.dumps(payload,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    with connect() as c:
        c.execute('BEGIN IMMEDIATE')
        existing=c.execute('SELECT request_hash,response FROM operations WHERE id=?',(key,)).fetchone()
        if existing:
            if existing[0]!=digest: raise ValueError('idempotency key reused with different payload')
            return json.loads(existing[1]),False
        result={'receipt':'mock_'+hashlib.sha256(key.encode()).hexdigest()[:16]}
        c.execute('INSERT INTO operations VALUES(?,?,?)',(key,digest,json.dumps(result)))
        return result,True

class Handler(BaseHTTPRequestHandler):
    def log_message(self,*args): pass
    def do_GET(self):
        if self.path != '/health': return self.respond(404,{'error':'not found'})
        self.respond(200,{'status':'ok'})
    def respond(self,status,obj):
        body=json.dumps(obj).encode(); self.send_response(status); self.send_header('Content-Type','application/json'); self.send_header('Content-Length',str(len(body))); self.end_headers(); self.wfile.write(body)
    def do_POST(self):
        if self.path!='/effects': return self.respond(404,{'error':'not found'})
        key=self.headers.get('Idempotency-Key','')
        try:
            n=int(self.headers.get('Content-Length','0'))
            if not key or len(key)>200 or not 1<=n<=16384: raise ValueError('invalid request')
            body=json.loads(self.rfile.read(n)); result,created=apply(key,body)
            # Drop the response only after the first durable commit, simulating an ambiguous outcome.
            if created and os.environ.get('PROVIDER_DROP_FIRST_RESPONSE')=='1':
                self.close_connection=True
                return
            self.respond(200,result)
        except (ValueError,TypeError) as exc: self.respond(400,{'error':str(exc)})

def main():
    init(); host=os.environ.get('PROVIDER_HOST','127.0.0.1'); port=int(os.environ.get('PROVIDER_PORT','8090'))
    print(f'Mock provider listening on {host}:{port}',flush=True)
    ThreadingHTTPServer((host,port),Handler).serve_forever()
if __name__=='__main__': main()
