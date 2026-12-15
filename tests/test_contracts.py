import unittest
from src.contracts import validate_event,timestamp,digest

BASE={"event_id":"E1","transaction_id":"T1","op":"I","version":1,"event_ts":"2026-01-01T01:00:00Z",
      "txn_ts":"2026-01-01T00:00:00Z","account_id":"A","amount_cents":-123,"currency":"USD","channel":"CARD","status":"POSTED"}

class ContractTests(unittest.TestCase):
    def test_amount_integer_not_boolean_or_float(self):
        for x in [True, 1.0, 0, "15", 10**11]:
            with self.subTest(x=x),self.assertRaises(ValueError):
                validate_event(dict(BASE,amount_cents=x),{"A":"USD"})
    def test_currency(self):
        with self.assertRaises(ValueError):
            validate_event(dict(BASE,currency="EUR"),{"A":"USD"})
    def test_unknown_account(self):
        with self.assertRaises(ValueError):
            validate_event(BASE,{})
    def test_timezone_required(self):
        with self.assertRaises(ValueError): timestamp("2026-01-01T00:00:00")
        self.assertEqual(timestamp("2026-01-01T01:00:00+01:00"),"2026-01-01T00:00:00Z")
    def test_delete_contract(self):
        row=validate_event({k:BASE[k] for k in ["event_id","transaction_id","op","version","event_ts"]}|{"op":"D"},{"A":"USD"})
        self.assertNotIn("amount_cents",row)
    def test_stable_hash(self):
        self.assertEqual(digest({"a":1,"b":2}),digest({"b":2,"a":1}))
