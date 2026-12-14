%sql
CREATE OR REPLACE VIEW ecommerce_fraud.gold.vw_fraud_by_reason AS
SELECT
    fraud_reason,
    COUNT(*) AS alert_count,
    SUM(transaction_amount) AS suspicious_amount
FROM (
    SELECT
        transaction_amount,
        EXPLODE(fraud_reasons) AS fraud_reason
    FROM ecommerce_fraud.gold.fraud_alerts
)
GROUP BY fraud_reason;
