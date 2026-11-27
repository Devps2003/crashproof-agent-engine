import os
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from platform_app import core

class PlatformTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); core.DB=os.path.join(self.tmp.name,'test.db'); core.init(); core.provision('a','token-a',1); core.provision('b','token-b',1)
    def tearDown(self): self.tmp.cleanup()
    def submit(self,tenant='a',key='key',**data): return core.submit(tenant,key,{'query':'hello',**data})[0]
    def test_idempotency_and_isolation(self):
        rid=self.submit(); self.assertEqual(rid,self.submit()); self.assertIsNone(core.get_run('b',rid))
        with self.assertRaises(ValueError): core.submit('a','key',{'query':'different'})
    def test_fairness_and_limit(self):
        self.submit(key='1'); self.submit(key='2'); b=self.submit('b')
        a=core.claim(); self.assertEqual(a['tenant'],'a'); self.assertEqual(core.claim()['id'],b); self.assertIsNone(core.claim())
    def test_retry_checkpoint_and_effect_dedup(self):
        rid=self.submit(fail_attempts=1); r=core.claim(); core.execute(r)
        with core.connect() as c: c.execute('UPDATE runs SET available_at=0 WHERE id=?',(rid,))
        r=core.claim(); core.execute(r); self.assertEqual(core.get_run('a',rid)['status'],'SUCCEEDED')
        with core.connect() as c: self.assertEqual(c.execute('SELECT count(*) FROM provider_effects').fetchone()[0],1)
    def test_fencing_and_recovery(self):
        rid=self.submit(); old=core.claim()
        with core.connect() as c: c.execute('UPDATE runs SET lease_until=0 WHERE id=?',(rid,))
        new=core.claim(); self.assertFalse(core.checkpoint(old,1)); core.execute(new); self.assertEqual(core.get_run('a',rid)['status'],'SUCCEEDED')
    def test_cancel(self):
        rid=self.submit(); core.cancel('a',rid); self.assertEqual(core.get_run('a',rid)['status'],'CANCELLED')
        rid=self.submit(key='other'); r=core.claim(); core.cancel('a',rid); core.execute(r); self.assertEqual(core.get_run('a',rid)['status'],'CANCELLED')
    def test_concurrent_claims_respect_limit(self):
        core.provision('a','token-a',5)
        for i in range(20): self.submit(key=str(i))
        with ThreadPoolExecutor(max_workers=20) as pool:
            claims=list(pool.map(lambda _:core.claim(),range(40)))
        claimed=[r for r in claims if r]
        self.assertEqual(len(claimed),5)
        self.assertEqual(len({r['id'] for r in claimed}),5)

    def test_multistep_effects_and_recovery(self):
        rid=self.submit(steps=[{'type':'sleep','duration_ms':1},{'type':'cpu','duration_ms':1},{'type':'fake_api'},{'type':'fake_api'}])
        original=core.claim(); self.assertTrue(core.checkpoint(original,1))
        with core.connect() as c: c.execute('UPDATE runs SET lease_until=0 WHERE id=?',(rid,))
        replacement=core.claim(); core.execute(replacement)
        self.assertEqual(core.get_run('a',rid)['result']['steps_completed'],4)
        with core.connect() as c: self.assertEqual(c.execute('SELECT count(*) FROM provider_effects').fetchone()[0],2)

    def test_ambiguous_effect_is_not_reported_as_safe_failure(self):
        rid=self.submit(max_attempts=1); run=core.claim()
        with core.connect() as c: c.execute("INSERT INTO effects VALUES(?,?,'INTENT',NULL)",(rid,rid+':effect'))
        core.fail(run,'connection lost')
        self.assertEqual(core.get_run('a',rid)['status'],'NEEDS_RECONCILIATION')

    def test_concurrent_idempotency(self):
        with ThreadPoolExecutor(max_workers=8) as pool: ids=list(pool.map(lambda _:self.submit(),range(20)))
        self.assertEqual(len(set(ids)),1)
if __name__=='__main__': unittest.main()
