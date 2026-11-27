"""Integration tests; TEST_DATABASE_URL must reference a disposable PostgreSQL database."""
import os
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

URL=os.getenv('TEST_DATABASE_URL')
if URL:
    os.environ['DATABASE_URL']=URL
    from distributed import app

@unittest.skipUnless(URL,'set TEST_DATABASE_URL to a disposable PostgreSQL database')
class DistributedDatabaseTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):app.init()
    def setUp(self):
        with app.db() as c:c.execute('TRUNCATE outbox,effects,events,runs,tenants RESTART IDENTITY CASCADE')
        app.tenant('a','a-token',2);app.tenant('b','b-token',2)
    def submit(self,tenant,key):return app.submit(tenant,key,{'query':'test','steps':[{'type':'sleep','duration_ms':0}]})[0]
    def test_idempotency_conflict(self):
        first=self.submit('a','same');self.assertEqual(first,self.submit('a','same'))
        with self.assertRaises(ValueError):app.submit('a','same',{'query':'different'})
    def test_rate_limit_preserves_idempotent_retry(self):
        with app.db() as c:c.execute("UPDATE tenants SET rate_per_second=0,burst=1,tokens=1 WHERE id='a'")
        rid=self.submit('a','one');self.assertEqual(rid,self.submit('a','one'))
        with self.assertRaises(app.RateLimited):self.submit('a','two')

    def test_atomic_capacity_and_outbox(self):
        for i in range(10):self.submit('a',str(i))
        with ThreadPoolExecutor(max_workers=10) as pool:list(pool.map(lambda _:app.schedule_one(),range(20)))
        with app.db() as c:
            self.assertEqual(c.execute("SELECT count(*) AS n FROM runs WHERE status='DISPATCHED'").fetchone()['n'],2)
            self.assertEqual(c.execute('SELECT count(*) AS n FROM outbox').fetchone()['n'],2)
    def test_outbox_retry_and_duplicate_claim(self):
        rid=self.submit('a','key');app.schedule_one()
        class Channel:
            def __init__(self):self.messages=[];self.fail=True
            def basic_publish(self,**kwargs):
                self.messages.append(kwargs['body'])
                if self.fail:raise RuntimeError('publisher failed')
        channel=Channel()
        with self.assertRaises(RuntimeError):app.relay_one(channel)
        with app.db() as c:self.assertIsNone(c.execute('SELECT delivered_at FROM outbox').fetchone()['delivered_at'])
        channel.fail=False;self.assertTrue(app.relay_one(channel));self.assertEqual(channel.messages[0],channel.messages[1])
        self.assertIsNotNone(app.claim(rid,1));self.assertIsNone(app.claim(rid,1))

    def test_one_hundred_duplicate_claims_have_one_winner(self):
        rid=self.submit('a','key');app.schedule_one()
        with ThreadPoolExecutor(max_workers=20) as pool:claims=list(pool.map(lambda _:app.claim(rid,1),range(100)))
        self.assertEqual(sum(r is not None for r in claims),1)

    def test_cancellation_completion_race_preserves_one_terminal_state(self):
        for i in range(20):
            rid=self.submit('a',str(i));self.assertTrue(app.schedule_one());run=app.claim(rid,1)
            with ThreadPoolExecutor(max_workers=2) as pool:
                attempts=[pool.submit(app.cancel,'a',rid),pool.submit(app.checkpoint,run,1,{'ok':True})]
                for future in attempts:future.result()
            with app.db() as c:
                row=c.execute('SELECT status FROM runs WHERE id=%s',(rid,)).fetchone()
                events=c.execute("SELECT count(*) AS n FROM events WHERE run_id=%s AND kind IN ('completed','cancelled')",(rid,)).fetchone()['n']
            self.assertIn(row['status'],('SUCCEEDED','CANCELLED'));self.assertLessEqual(events,1)
            self.assertFalse(app.checkpoint(run,1,{'again':True}))

    def test_fencing_and_recovery(self):
        rid=self.submit('a','key');self.assertTrue(app.schedule_one());old=app.claim(rid,1);self.assertTrue(app.checkpoint(old,1))
        with app.db() as c:c.execute("UPDATE runs SET lease_until=now()-interval '1 second' WHERE id=%s",(rid,))
        self.assertEqual(app.reap(),1);self.assertTrue(app.schedule_one());new=app.claim(rid,2)
        self.assertFalse(app.checkpoint(old,1,{'bad':True}));self.assertTrue(app.checkpoint(new,1,{'ok':True}))
    def test_lease_expires_while_waiting_on_row_lock(self):
        rid=self.submit('a','key'); app.schedule_one(); run=app.claim(rid,1)
        with app.db() as c:c.execute("UPDATE runs SET lease_until=clock_timestamp()+interval '0.5 second' WHERE id=%s",(rid,))
        lock=app.db();lock.execute('SELECT id FROM runs WHERE id=%s FOR UPDATE',(rid,));out=[]
        thread=threading.Thread(target=lambda:out.append(app.checkpoint(run,1,{'stale':True})))
        try:
            thread.start();time.sleep(1);lock.commit()
        finally:lock.close();thread.join(timeout=5)
        self.assertEqual(out,[False])

    def test_claim_rejects_lease_expired_while_waiting(self):
        rid=self.submit('a','key');app.schedule_one()
        with app.db() as c:c.execute("UPDATE runs SET lease_until=clock_timestamp()+interval '0.5 second' WHERE id=%s",(rid,))
        lock=app.db();lock.execute('SELECT id FROM runs WHERE id=%s FOR UPDATE',(rid,));out=[]
        thread=threading.Thread(target=lambda:out.append(app.claim(rid,1)))
        try:
            thread.start();time.sleep(1);lock.commit()
        finally:lock.close();thread.join(timeout=5)
        self.assertEqual(out,[None])

    def test_pending_outbox_does_not_redispatch(self):
        rid=self.submit('a','key'); app.schedule_one()
        for _ in range(4):
            with app.db() as c:c.execute("UPDATE runs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=%s",(rid,))
            self.assertEqual(app.reap(),0);self.assertFalse(app.schedule_one())
        with app.db() as c:self.assertEqual(c.execute('SELECT count(*) AS n FROM outbox WHERE run_id=%s',(rid,)).fetchone()['n'],1)

    def test_idle_tenant_has_no_unbounded_catchup(self):
        with app.db() as c:c.execute("UPDATE tenants SET virtual_finish=100 WHERE id='a'")
        for i in range(4):self.submit('a',str(i));self.submit('b',str(i))
        app.tenant('a','a-token',10);app.tenant('b','b-token',10)
        for _ in range(4):self.assertTrue(app.schedule_one())
        with app.db() as c:rows=c.execute("SELECT tenant,count(*) AS n FROM runs WHERE status='DISPATCHED' GROUP BY tenant").fetchall()
        self.assertEqual({r['tenant']:r['n'] for r in rows},{'a':2,'b':2})

    def test_unresolved_effect(self):
        rid=self.submit('a','key');app.schedule_one();r=app.claim(rid,1)
        with app.db() as c:
            c.execute("UPDATE runs SET max_attempts=1 WHERE id=%s",(rid,));c.execute("INSERT INTO effects(run_id,operation_id,status) VALUES(%s,%s,'INTENT')",(rid,rid+':0'))
        app.fail(r,'connection lost')
        with app.db() as c:self.assertEqual(c.execute('SELECT status FROM runs WHERE id=%s',(rid,)).fetchone()['status'],'NEEDS_RECONCILIATION')
    def test_weighted_order(self):
        app.tenant('a','a-token',100,2);app.tenant('b','b-token',100,1)
        for i in range(10):self.submit('a',str(i));self.submit('b',str(i))
        for _ in range(9):self.assertTrue(app.schedule_one())
        with app.db() as c:rows=c.execute("SELECT tenant,count(*) AS n FROM runs WHERE status='DISPATCHED' GROUP BY tenant").fetchall()
        counts={x['tenant']:x['n'] for x in rows};self.assertEqual(counts,{'a':6,'b':3})
