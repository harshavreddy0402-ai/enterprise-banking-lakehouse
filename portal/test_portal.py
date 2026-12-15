"""Integration tests for the HTTP portal with synthetic data."""
import json
import tempfile
import threading
import unittest
from pathlib import Path
from urllib.request import urlopen
from urllib.error import HTTPError
from http.server import ThreadingHTTPServer
from src.generate import generate
from src.pipeline import pipeline
from portal.app import Portal


class PortalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp=tempfile.TemporaryDirectory()
        root=Path(cls.temp.name)
        generate(root/"source",5000,42)
        cls.expected=pipeline(root/"source",root/"warehouse.sqlite")
        cls.portal=Portal(root/"warehouse.sqlite")
        cls.server=ThreadingHTTPServer(("127.0.0.1",0),cls.portal.handler())
        cls.thread=threading.Thread(target=cls.server.serve_forever,daemon=True)
        cls.thread.start()
        cls.base="http://127.0.0.1:"+str(cls.server.server_port)

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown();cls.server.server_close();cls.thread.join();cls.temp.cleanup()

    def get(self,path):
        with urlopen(self.base+path) as r:return json.load(r)

    def test_assets(self):
        for path in ("/","/styles.css","/app.js"):
            with urlopen(self.base+path) as r:
                self.assertEqual(r.status,200);self.assertGreater(len(r.read()),100)

    def test_overview_matches_gold(self):
        d=self.get("/api/overview")
        self.assertEqual(d["count"]["txn_count"],self.expected["published_posted_transactions"])
        self.assertEqual(sum(r["txn_count"] for r in d["totals"]),d["count"]["txn_count"])

    def test_currency_and_csv(self):
        d=self.get("/api/transactions?currency=USD")
        self.assertTrue(d["rows"]);self.assertTrue(all(r["currency"]=="USD" for r in d["rows"]))
        with urlopen(self.base+"/api/transactions.csv?currency=USD") as r:
            self.assertIn("text/csv",r.headers["Content-Type"])
            self.assertEqual(len(r.read().decode().splitlines())-1,d["total"])

    def test_pagination_and_detail(self):
        first=self.get("/api/transactions");second=self.get("/api/transactions?page=2")
        self.assertFalse(set(r["transaction_id"] for r in first["rows"]) & set(r["transaction_id"] for r in second["rows"]))
        t=first["rows"][0]
        row=self.get("/api/transaction?id="+t["transaction_id"])
        self.assertEqual(row["silver"][0]["transaction_id"],t["transaction_id"])
        self.assertEqual(row["gold"][0]["amount_cents"],t["amount_cents"])
        cust=self.get("/api/customer?id="+t["customer_id"])
        self.assertTrue(cust["history"]);self.assertTrue(cust["accounts"])

    def test_operational_endpoints(self):
        r=self.get("/api/reconciliation")
        self.assertEqual(len(r["rows"]),self.expected["reconciliation_groups"])
        self.assertTrue(all(x["result"]=="MATCH" for x in r["rows"]))
        self.assertEqual(self.get("/api/quality")["quarantine_total"],self.expected["audit"]["quarantined"])
        self.assertEqual(len(self.get("/api/pipeline")["batches"]),self.expected["batches"])
        self.assertEqual(self.get("/api/customers")["total"],500)
        self.assertEqual(self.get("/api/accounts")["total"],1500)

    def test_invalid_routes_and_injection(self):
        for route in ("/api/unknown","/private.txt","/api/transactions?page=invalid"):
            with self.assertRaises(HTTPError):self.get(route)
        self.assertEqual(self.get("/api/transactions?q=%27%20OR%201%3D1--")["total"],0)


if __name__=="__main__":unittest.main()
