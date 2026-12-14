%sql
CREATE OR REPLACE VIEW ecommerce_fraud.gold.vw_customer_risk AS
SELECT
    customer_id,
    customer_name,
    COUNT(*) AS total_transactions,
    SUM(CASE WHEN is_fraud_alert THEN 1 ELSE 0 END)
        AS fraud_alert_count,
    MAX(fraud_score) AS highest_fraud_score,
    SUM(
        CASE
            WHEN is_fraud_alert THEN transaction_amount
            ELSE 0
        END
    ) AS suspicious_amount
FROM ecommerce_fraud.gold.transaction_risk
GROUP BY customer_id, customer_name;
