"""Reproducible local process-failure experiments; uses a fresh temporary database."""
import argparse
import json
import os
import platform
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from platform_app import core

p=argparse.ArgumentParser()
p.add_argument('scenario',choices=['worker','payment','zombie'])
p.add_argument('--count',type=int,default=10000)
p.add_argument('--timeout',type=int,default=900)
p.add_argument('--output',default='results/latest.json')
args=p.parse_args()
if args.count < 1: p.error('--count must be positive')
start=time.monotonic(); procs=[]

def wait_for(predicate, timeout, description):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        value=predicate()
        if value: return value
        time.sleep(.05)
    raise TimeoutError(description)

def spawn(fault=False, hold=False):
    env=os.environ.copy(); env.update(PLATFORM_DB=core.DB,LEASE_SECONDS='2',WORKERS='0')
    if fault: env['FAULT_AFTER_PROVIDER_COMMIT']='1'
    if hold: env['HOLD_AFTER_CHECKPOINT']='1'
    proc=subprocess.Popen([sys.executable,'-m','platform_app','worker'],cwd=ROOT,env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    procs.append(proc); return proc

def counts():
    with core.connect() as c: return dict(c.execute('SELECT status,count(*) FROM runs GROUP BY status').fetchall())

try:
    with tempfile.TemporaryDirectory(prefix='crashproof-') as tmp:
        core.DB=str(Path(tmp)/'state.db'); core.LEASE=2; core.MAX_QUEUE=max(10000,args.count+1)
        core.init(); core.provision('experiment','local-token',4)
        n=args.count if args.scenario=='worker' else 1
        # Give the first task enough time to kill its current owner after checkpoint 1.
        for i in range(n):
            delay=3000 if args.scenario=='worker' and i==0 else 0
            core.submit('experiment',str(i),{'query':f'experiment-{i}','mock_delay_ms':delay,'timeout_seconds':1800,'max_attempts':5})
        accepted=time.monotonic()
        if args.scenario=='worker':
            # Kill the owner after its first durable checkpoint.
            victim=spawn(hold=True)
            def claimed():
                with core.connect() as c:
                    return c.execute("SELECT id FROM runs WHERE idem='0' AND status='RUNNING' AND step=1").fetchone()
            row=wait_for(claimed,20,'worker did not claim first run')
            victim.kill(); victim.wait(timeout=5)
            for _ in range(4): spawn()
            def finished():
                status=counts(); return status if sum(status.get(x,0) for x in ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT','NEEDS_RECONCILIATION'))==n else None
            status=wait_for(finished,args.timeout,'work did not drain')
        elif args.scenario=='payment':
            victim=spawn(True); victim.wait(timeout=20)
            if victim.returncode!=86: raise AssertionError(f'fault hook did not fire: {victim.returncode}')
            spawn(); status=wait_for(lambda: counts() if counts().get('SUCCEEDED')==1 else None,30,'payment did not recover')
        else:
            old=core.claim()
            with core.connect() as c: c.execute('UPDATE runs SET lease_until=0 WHERE id=?',(old['id'],))
            new=core.claim(); rejected=not core.checkpoint(old,3,{'bad':True})
            core.execute(new); status=counts()
            if not rejected: raise AssertionError('stale completion was accepted')
        with core.connect() as c:
            total=c.execute('SELECT count(*) FROM runs').fetchone()[0]
            terminal_events=c.execute("SELECT count(*) FROM (SELECT run_id FROM events WHERE kind IN ('completed','timed_out','cancelled') GROUP BY run_id HAVING count(*)>1)").fetchone()[0]
            effects=c.execute('SELECT count(*) FROM provider_effects').fetchone()[0]
            recovered=c.execute("SELECT count(*) FROM events WHERE kind='lease_expired'").fetchone()[0]
            incomplete=c.execute("SELECT count(*) FROM runs WHERE status NOT IN ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT','NEEDS_RECONCILIATION')").fetchone()[0]
            timeline=[dict(x) for x in c.execute('SELECT at,kind,detail FROM events WHERE run_id=(SELECT id FROM runs WHERE idem=\'0\') ORDER BY id')]
            ledger=c.execute("SELECT count(*) FROM effects WHERE status='CONFIRMED'").fetchone()[0]
        if total!=n or incomplete or terminal_events or status.get('SUCCEEDED',0)!=n or effects!=n or ledger!=n: raise AssertionError('audit failed')
        if args.scenario in ('worker','payment') and recovered<1: raise AssertionError('recovery not observed')
        report={'scenario':args.scenario,'accepted':n,'statuses':status,'incomplete':incomplete,'conflicting_terminal_event_runs':terminal_events,'provider_effects':effects,'confirmed_effects':ledger,'expired_leases':recovered,'submission_seconds':round(accepted-start,3),'elapsed_seconds':round(time.monotonic()-start,3),'hardware':platform.platform(),'machine':platform.machine(),'python':platform.python_version(),'worker_processes':4 if args.scenario=='worker' else (1 if args.scenario=='payment' else 0),'timeline_first_run':timeline,'database':'SQLite WAL, local filesystem','notes':'Synthetic workload; process kill and lease recovery on one machine. No external broker or multi-host fault domain.'}
        target=ROOT/args.output; target.parent.mkdir(parents=True,exist_ok=True); target.write_text(json.dumps(report,indent=2)+'\n'); print(json.dumps(report,indent=2))
finally:
    for proc in procs:
        if proc.poll() is None: proc.terminate()
    for proc in procs:
        try: proc.wait(timeout=5)
        except subprocess.TimeoutExpired: proc.kill(); proc.wait()
