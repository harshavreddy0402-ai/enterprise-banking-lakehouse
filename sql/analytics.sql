-- Within-currency reporting. Never sum distinct currencies into one monetary total.
SELECT txn_day,currency,txn_count,debit_cents,credit_cents,net_cents,
       SUM(net_cents) OVER(PARTITION BY currency ORDER BY txn_day ROWS UNBOUNDED PRECEDING) AS cumulative_net_cents,
       SUM(txn_count) OVER(PARTITION BY currency ORDER BY txn_day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS trailing_7_observed_days_count
FROM gold_daily_currency ORDER BY currency,txn_day;
