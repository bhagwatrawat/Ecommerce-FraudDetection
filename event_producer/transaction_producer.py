import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from azure.eventhub import EventData, EventHubProducerClient

CONNECTION_STRING = "Endpoint=sb://evhns-ecommerce-fraud-dev.servicebus.windows.net/;SharedAccessKeyName=producer-pl-eh;SharedAccessKey=ACCESS_EKY;EntityPath=evh-transactions"
EVENT_HUB_NAME = "evh-transactions"

producer = EventHubProducerClient.from_connection_string(
    conn_str=CONNECTION_STRING,
    eventhub_name=EVENT_HUB_NAME
)

payment_methods = [
    "CREDIT_CARD",
    "DEBIT_CARD",
    "UPI",
    "NET_BANKING",
    "WALLET"
]

countries = [
    "India",
    "India",
    "India",
    "Singapore",
    "United Arab Emirates",
    "United States"
]

cities = [
    "Delhi",
    "Gurugram",
    "Noida",
    "Mumbai",
    "Bengaluru",
    "Pune"
]


def create_transaction(sequence_number):
    customer_id = random.randint(1, 208)
    product_id = random.randint(1, 194)
    quantity = random.randint(1, 5)
    unit_price = round(random.uniform(-1000, 15000), 2)

    # Approximately 5% intentionally suspicious amounts.
    if random.random() < 0.05:
        unit_price = round(random.uniform(25000, 70000), 2)
        quantity = random.randint(-1, 5)

    billing_country = "India"

    shipping_country = (
        random.choice(countries)
        if random.random() < 0.10
        else billing_country
    )

    transaction = {
        "transaction_id": f"TXN-{uuid.uuid4()}",
        "sequence_number": sequence_number,
        "customer_id": customer_id,
        "product_id": product_id,
        "quantity": quantity,
        "unit_price": unit_price,
        "transaction_amount": round(quantity * unit_price, 2),
        "payment_method": random.choice(payment_methods),
        "card_number_masked": (
            f"XXXX-XXXX-XXXX-{random.randint(1000, 9999)}"
        ),
        "device_id": f"DEV-{random.randint(1, 300)}",
        "ip_address": (
            f"{random.randint(1, 223)}."
            f"{random.randint(0, 255)}."
            f"{random.randint(0, 255)}."
            f"{random.randint(1, 254)}"
        ),
        "billing_country": billing_country,
        "shipping_country": shipping_country,
        "shipping_city": random.choice(cities),
        "event_time": datetime.now(timezone.utc).isoformat(),
        "event_type": "PURCHASE"
    }

    return transaction


try:
    sequence = 1

    while True:
        event_batch = producer.create_batch()

        for _ in range(10):
            transaction = create_transaction(sequence)
            event_batch.add(
                EventData(json.dumps(transaction))
            )

            print(
                transaction["transaction_id"],
                transaction["transaction_amount"]
            )

            sequence += 1

        producer.send_batch(event_batch)
        print("Sent batch of 10 transactions")

        time.sleep(5)

finally:
    producer.close()
