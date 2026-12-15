import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from src.generate import generate
from src.pipeline import open_db,dimensions,ingest_batch
from tests.test_contracts import BASE

class CDCTests(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        self.root=Path(self.tmp.name)
        generate(self.root/"source",20)
        self.conn=open_db(self.root/"state.db")
        self.accounts=dimensions(self.conn,self.root/"source")
        self.account=next(k for k,v in self.accounts.items() if v=="USD")
        self.event=dict(BASE,account_id=self.account)
    def tearDown(self):
        self.conn.close();self.tmp.cleanup()
    def batch(self,name,events):
        p=self.root/name
        p.write_text("".join(json.dumps(e)+"\n" for e in events))
        return p
    def test_identical_duplicates(self):
        report=ingest_batch(self.conn,self.batch("one.jsonl",[self.event,self.event]),self.accounts)
        self.assertEqual((report["applied"],report["duplicate"]),(1,1))
    def test_collision_quarantined(self):
        report=ingest_batch(self.conn,self.batch("one.jsonl",[self.event,dict(self.event,amount_cents=500)]),self.accounts)
        self.assertEqual(report["quarantined"],1)
        self.assertEqual(self.conn.execute("SELECT amount_cents FROM silver_transaction").fetchone()[0],-123)
    def test_stale_update(self):
        update=dict(self.event,event_id="E2",op="U",version=2,amount_cents=500)
        report=ingest_batch(self.conn,self.batch("one.jsonl",[update,self.event]),self.accounts)
        self.assertEqual(report["stale"],1)
        self.assertEqual(self.conn.execute("SELECT amount_cents FROM silver_transaction").fetchone()[0],500)
    def test_tombstone_prevents_resurrection(self):
        deleted=dict(self.event,event_id="E3",op="D",version=3)
        ingest_batch(self.conn,self.batch("one.jsonl",[deleted,self.event]),self.accounts)
        row=self.conn.execute("SELECT deleted,source_version FROM silver_transaction").fetchone()
        self.assertEqual(tuple(row),(1,3))
    def test_same_version_conflict(self):
        report=ingest_batch(self.conn,self.batch("one.jsonl",[self.event,dict(self.event,event_id="E2",amount_cents=12)]),self.accounts)
        self.assertEqual(report["quarantined"],1)
    def test_batch_idempotency_and_immutability(self):
        p=self.batch("one.jsonl",[self.event])
        ingest_batch(self.conn,p,self.accounts)
        self.assertTrue(ingest_batch(self.conn,p,self.accounts)["skipped"])
        self.batch("one.jsonl",[dict(self.event,amount_cents=12)])
        with self.assertRaisesRegex(ValueError,"immutable batch changed"):
            ingest_batch(self.conn,p,self.accounts)
    def test_malformed_rows_retained(self):
        p=self.root/"bad.jsonl";p.write_text("not json\n[]\n")
        r=ingest_batch(self.conn,p,self.accounts)
        self.assertEqual(r["quarantined"],2)
        self.assertEqual(self.conn.execute("SELECT count(*) FROM bronze_raw").fetchone()[0],2)
