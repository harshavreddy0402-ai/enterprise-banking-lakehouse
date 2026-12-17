import sqlite3
import unittest
from portal.app import cashflow


class FlowTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            CREATE TABLE customer_history(customer_sk INTEGER, segment TEXT);
            INSERT INTO customer_history VALUES (1,'Retail'),(2,'Business');
            CREATE TABLE gold_fact_transaction(customer_sk INTEGER, txn_day TEXT,
                currency TEXT, amount_cents INTEGER);
            INSERT INTO gold_fact_transaction VALUES
              (1,'2026-01-01','USD',100), (1,'2026-01-01','USD',-25),
              (1,'2026-01-07','USD',10), (2,'2026-01-08','USD',-30),
              (1,'2026-01-08','EUR',900);
        """)

    def test_calendar_window_and_currency_boundary(self):
        euro, last, previous, first = cashflow(self.db, {})
        self.assertEqual(euro["cumulative_cents"], 900)
        self.assertEqual(first["txn_count"], 2)
        self.assertEqual(previous["week_cents"], 85)
        self.assertEqual(last["week_cents"], -20)
        self.assertEqual(last["cumulative_cents"], 55)

    def test_drawdown_does_not_look_ahead_or_mix_currencies(self):
        euro, last, previous, first = cashflow(self.db, {})
        self.assertEqual([r["drawdown_cents"] for r in (first, previous, last, euro)],
                         [0, 0, 30, 0])

    def test_initial_loss_and_recovery(self):
        self.db.execute("INSERT INTO gold_fact_transaction VALUES (2,'2026-01-09','USD',40)")
        gain, loss = cashflow(self.db, {"segment":["Business"]})
        self.assertEqual(loss["drawdown_cents"], 30)
        self.assertEqual(gain["drawdown_cents"], 0)

    def test_filter_before_running_total(self):
        rows = cashflow(self.db, {"currency":["USD"], "start":["2026-01-02"],
                                  "segment":["Retail"]})
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["cumulative_cents"], 10)
        self.assertEqual(cashflow(self.db, {"currency":["ZZZ"]}), [])


if __name__ == "__main__":
    unittest.main()
