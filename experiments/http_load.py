"""Start an isolated API and HTTP mock provider and run the HTTP load generator."""
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
def port():
    with socket.socket() as s: s.bind(('127.0.0.1',0)); return s.getsockname()[1]
def ready(url):
    for _ in range(100):
        try:
            with urllib.request.urlopen(url,timeout=.5): return
        except OSError: time.sleep(.05)
    raise RuntimeError('service did not start: '+url)
with tempfile.TemporaryDirectory(prefix='crashproof-http-') as tmp:
    a,b=port(),port(); env=os.environ.copy(); env.update(PLATFORM_DB=tmp+'/platform.db',PROVIDER_DB=tmp+'/provider.db',PORT=str(a),PROVIDER_PORT=str(b),PROVIDER_URL=f'http://127.0.0.1:{b}',WORKERS='4')
    subprocess.run([sys.executable,'-m','platform_app','tenant','demo','demo-token','--concurrency','4'],cwd=ROOT,env=env,check=True)
    processes=[]
    try:
        processes.append(subprocess.Popen([sys.executable,'-m','platform_app.provider'],cwd=ROOT,env=env,stdout=subprocess.DEVNULL))
        processes.append(subprocess.Popen([sys.executable,'-m','platform_app','serve'],cwd=ROOT,env=env,stdout=subprocess.DEVNULL))
        ready(f'http://127.0.0.1:{a}/health'); ready(f'http://127.0.0.1:{b}/health')
        subprocess.run([sys.executable,'load_test.py','--url',f'http://127.0.0.1:{a}',*sys.argv[1:]],cwd=ROOT,env=env,check=True)
    finally:
        for p in processes: p.terminate()
        for p in processes: p.wait(timeout=5)
