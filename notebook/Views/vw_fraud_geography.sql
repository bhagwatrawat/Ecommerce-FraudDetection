%sql
    CREATE OR REPLACE VIEW ecommerce_fraud.gold.vw_fraud_geography AS
    SELECT
        shipping_country,
        shipping_city,
        COUNT(*) AS alert_count,
        SUM(transaction_amount) AS suspicious_amount,
        AVG(fraud_score) AS average_fraud_score
    FROM ecommerce_fraud.gold.fraud_alerts
    GROUP BY shipping_country, shipping_city;
