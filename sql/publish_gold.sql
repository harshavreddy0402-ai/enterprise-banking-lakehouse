DELETE FROM gold_fact_transaction;
INSERT INTO gold_fact_transaction
SELECT s.transaction_id, substr(s.txn_ts,1,10), s.account_id, c.customer_sk,
       s.currency, s.channel, s.amount_cents
FROM silver_transaction s
JOIN account a ON a.account_id=s.account_id
JOIN customer_history c ON c.customer_id=a.customer_id
 AND substr(s.txn_ts,1,10)>=c.effective_from
 AND (c.effective_to IS NULL OR substr(s.txn_ts,1,10)<c.effective_to)
WHERE s.deleted=0 AND s.status='POSTED';
DELETE FROM gold_daily_currency;
INSERT INTO gold_daily_currency
SELECT txn_day,currency,count(*),
       sum(CASE WHEN amount_cents<0 THEN -amount_cents ELSE 0 END),
       sum(CASE WHEN amount_cents>0 THEN amount_cents ELSE 0 END),
       sum(amount_cents)
FROM gold_fact_transaction GROUP BY txn_day,currency;
DELETE FROM gold_channel_segment;
INSERT INTO gold_channel_segment
SELECT f.currency,f.channel,c.segment,count(*),
       sum(CASE WHEN f.amount_cents<0 THEN -f.amount_cents ELSE 0 END),
       sum(CASE WHEN f.amount_cents>0 THEN f.amount_cents ELSE 0 END)
FROM gold_fact_transaction f JOIN customer_history c USING(customer_sk)
GROUP BY f.currency,f.channel,c.segment;
