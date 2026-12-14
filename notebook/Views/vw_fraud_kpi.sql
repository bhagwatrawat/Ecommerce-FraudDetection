%sql
CREATE OR REPLACE VIEW ecommerce_fraud.gold.vw_fraud_kpi AS
SELECT
    DATE(event_timestamp) AS transaction_date,
    COUNT(*) AS total_transactions,
    SUM(transaction_amount) AS total_transaction_amount,
    SUM(CASE WHEN is_fraud_alert THEN 1 ELSE 0 END)
        AS fraud_alert_count,
    SUM(
        CASE
            WHEN is_fraud_alert THEN transaction_amount
            ELSE 0
        END
    ) AS suspicious_amount,
    ROUND(
        100.0 * SUM(CASE WHEN is_fraud_alert THEN 1 ELSE 0 END)
        / COUNT(*),
        2
    ) AS fraud_alert_percentage
FROM ecommerce_fraud.gold.transaction_risk
GROUP BY DATE(event_timestamp);
