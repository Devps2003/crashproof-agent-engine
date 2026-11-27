import argparse
from . import core
from .server import main, worker
p=argparse.ArgumentParser(); sub=p.add_subparsers(dest='cmd',required=True)
sub.add_parser('serve')
sub.add_parser('worker')
a=sub.add_parser('tenant'); a.add_argument('id'); a.add_argument('token'); a.add_argument('--concurrency',type=int,default=2)
a=p.parse_args(); core.init()
if a.cmd=='tenant': core.provision(a.id,a.token,a.concurrency); print('tenant provisioned')
elif a.cmd=='worker': worker()
else: main()
