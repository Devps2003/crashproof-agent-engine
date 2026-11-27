import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.request

ROOT=os.path.dirname(os.path.dirname(__file__))
def free_port():
    with socket.socket() as s: s.bind(('127.0.0.1',0)); return s.getsockname()[1]
def call(url, body=None, headers=None):
    request=urllib.request.Request(url,data=json.dumps(body).encode() if body is not None else None,headers=headers or {})
    with urllib.request.urlopen(request,timeout=2) as response: return response.read()
def wait(fn, seconds=15):
    end=time.monotonic()+seconds
    while time.monotonic()<end:
        try:
            result=fn()
            if result: return result
        except (OSError,ValueError): pass
        time.sleep(.05)
    raise AssertionError('timed out waiting for service or outcome')

class HTTPIntegration(unittest.TestCase):
    def test_lost_provider_response_and_api(self):
        with tempfile.TemporaryDirectory() as tmp:
            api,provider=free_port(),free_port(); db=os.path.join(tmp,'platform.db'); provider_db=os.path.join(tmp,'provider.db')
            env=os.environ.copy(); env.update(PLATFORM_DB=db,PROVIDER_DB=provider_db,PORT=str(api),PROVIDER_PORT=str(provider),PROVIDER_URL=f'http://127.0.0.1:{provider}',PROVIDER_DROP_FIRST_RESPONSE='1',WORKERS='2',LEASE_SECONDS='2')
            subprocess.run([sys.executable,'-m','platform_app','tenant','test','secret','--concurrency','2'],env=env,cwd=ROOT,check=True,stdout=subprocess.DEVNULL)
            procs=[]
            try:
                procs.append(subprocess.Popen([sys.executable,'-m','platform_app.provider'],env=env,cwd=ROOT,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL))
                procs.append(subprocess.Popen([sys.executable,'-m','platform_app','serve'],env=env,cwd=ROOT,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL))
                base=f'http://127.0.0.1:{api}'
                wait(lambda:call(base+'/health')); wait(lambda:call(f'http://127.0.0.1:{provider}/health'))
                headers={'Authorization':'Bearer secret','Idempotency-Key':'http-test','Content-Type':'application/json'}
                payload={'query':'test external effect','max_attempts':5}
                run=json.loads(call(base+'/v1/runs',payload,headers)); duplicate=json.loads(call(base+'/v1/runs',payload,headers)); self.assertEqual(run['run_id'],duplicate['run_id'])
                def terminal():
                    state=json.loads(call(base+'/v1/runs/'+run['run_id'],headers=headers))
                    return state if state['status'] in ('SUCCEEDED','FAILED') else None
                state=wait(terminal); self.assertEqual(state['status'],'SUCCEEDED'); self.assertGreaterEqual(state['attempt'],2)
                with sqlite3.connect(provider_db) as c: self.assertEqual(c.execute('select count(*) from operations').fetchone()[0],1)
                with sqlite3.connect(db) as c: self.assertEqual(c.execute("select count(*) from effects where status='CONFIRMED'").fetchone()[0],1)
                self.assertIn(b'crashproof_runs',call(base+'/metrics'))
            finally:
                for p in procs: p.terminate()
                for p in procs: p.wait(timeout=5)
if __name__=='__main__': unittest.main()
