import csv
from pathlib import Path
import tempfile
import unittest
from src.generate import generate
from src.pipeline import pipeline,open_db,reconcile,source_controls
from src.reporting import export

class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.root=Path(self.tmp.name)
        self.source=self.root/"source";self.db=self.root/"state.db"
        self.manifest=generate(self.source,800,seed=11)
    def tearDown(self):self.tmp.cleanup()
    def test_full_run_matches_source(self):
        result=pipeline(self.source,self.db,max_quarantine_rate=.1)
        self.assertEqual(result["result"],"PUBLISHED")
        self.assertEqual(result["published_posted_transactions"],self.manifest["expected_posted_transactions"])
        self.assertEqual(result["active_transactions"],self.manifest["expected_active_transactions"])
        self.assertEqual(result["reconciliation_mismatches"],0)
        self.assertEqual(result["audit"]["raw_records"],self.manifest["events"])
    def test_replay_has_no_new_batches(self):
        first=pipeline(self.source,self.db,max_quarantine_rate=.1)
        second=pipeline(self.source,self.db,max_quarantine_rate=.1)
        self.assertEqual(second["batches_new"],0)
        self.assertEqual(second["audit"],first["audit"])
        self.assertEqual(second["published_posted_transactions"],first["published_posted_transactions"])
    def test_gate_preserves_existing_gold(self):
        first=pipeline(self.source,self.db,max_quarantine_rate=.1)
        controls=self.source/"legacy_controls.csv"
        with controls.open() as f: data=list(csv.DictReader(f))
        data[0]["debit_cents"]=str(int(data[0]["debit_cents"])+500)
        with controls.open("w",newline="") as f:
            w=csv.DictWriter(f,fieldnames=list(data[0]));w.writeheader();w.writerows(data)
        second=pipeline(self.source,self.db,max_quarantine_rate=.1)
        self.assertEqual(second["result"],"BLOCKED")
        self.assertEqual(second["reconciliation_mismatches"],1)
        self.assertEqual(second["published_posted_transactions"],first["published_posted_transactions"])
    def test_quarantine_threshold_blocks_new_gold(self):
        result=pipeline(self.source,self.db,max_quarantine_rate=0)
        self.assertEqual(result["result"],"BLOCKED")
        self.assertEqual(result["published_posted_transactions"],0)
    def test_scd2_fact_uses_asof_segment(self):
        pipeline(self.source,self.db,max_quarantine_rate=.1)
        conn=open_db(self.db)
        invalid=conn.execute("""SELECT count(*) FROM gold_fact_transaction f JOIN customer_history c USING(customer_sk)
         WHERE f.txn_day<c.effective_from OR (c.effective_to IS NOT NULL AND f.txn_day>=c.effective_to)""").fetchone()[0]
        self.assertEqual(invalid,0)
        self.assertGreater(conn.execute("SELECT count(*) FROM customer_history WHERE effective_to IS NOT NULL").fetchone()[0],0)
        conn.close()
    def test_missing_groups_are_not_ignored(self):
        pipeline(self.source,self.db,max_quarantine_rate=.1)
        control=self.source/"legacy_controls.csv"
        lines=control.read_text().splitlines()
        control.write_text("\n".join([lines[0]]+lines[2:])+"\n")
        conn=open_db(self.db)
        result=reconcile(conn,control,"test-missing")
        self.assertIn("UNEXPECTED_TARGET",{r[-1] for r in result})
        conn.close()
    def test_exports(self):
        r=pipeline(self.source,self.db,max_quarantine_rate=.1)
        out=self.root/"reports";export(self.db,r,out)
        self.assertIn("Banking data operations",(out/"dashboard.html").read_text())
        self.assertIn("currency,txn_count",(out/"daily_currency.csv").read_text().splitlines()[0])
        self.assertEqual(len(list(out.iterdir())),7)
