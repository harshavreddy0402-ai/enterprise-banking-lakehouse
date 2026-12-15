SELECT substr(txn_ts,1,10) AS day, currency, count(*) AS txn_count,
       sum(CASE WHEN amount_cents<0 THEN -amount_cents ELSE 0 END) AS debit_cents,
       sum(CASE WHEN amount_cents>0 THEN amount_cents ELSE 0 END) AS credit_cents
FROM silver_transaction WHERE deleted=0 AND status='POSTED'
GROUP BY substr(txn_ts,1,10),currency
ORDER BY day,currency;
