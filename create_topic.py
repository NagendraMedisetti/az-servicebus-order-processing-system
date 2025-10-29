# create_topic.py
"""
Idempotent script to create the 'orders-topic' and four subscriptions:
inventory, payment, shipping, notifier.
"""

import os
from azure.servicebus.management import ServiceBusAdministrationClient
from azure.core.exceptions import ResourceNotFoundError, HttpResponseError

SERVICE_BUS_CONNECTION_STR = os.getenv("SERVICE_BUS_CONNECTION_STR")
TOPIC_NAME = os.getenv("TOPIC_NAME", "orderprocessingsystem")
SUBSCRIPTIONS = [
    os.getenv("SUB_INVENTORY", "inventory"),
    os.getenv("SUB_PAYMENT", "payment"),
    os.getenv("SUB_SHIPPING", "shipping"),
    os.getenv("SUB_NOTIFIER", "notifier"),
]

admin = ServiceBusAdministrationClient.from_connection_string(SERVICE_BUS_CONNECTION_STR)

def ensure_topic(topic_name: str):
    try:
        admin.get_topic(topic_name)
        print(f"Topic exists: {topic_name}")
    except ResourceNotFoundError:
        admin.create_topic(topic_name, enable_partitioning=True, requires_duplicate_detection=True)
        print(f"Created topic: {topic_name}")

def ensure_subscription(topic_name: str, subscription_name: str):
    try:
        admin.get_subscription(topic_name, subscription_name)
        print(f"Subscription exists: {subscription_name}")
    except ResourceNotFoundError:
        admin.create_subscription(topic_name, subscription_name)
        print(f"Created subscription: {subscription_name}")

def ensure_resources():
    try:
        ensure_topic(TOPIC_NAME)
        for sub in SUBSCRIPTIONS:
            ensure_subscription(TOPIC_NAME, sub)
    except HttpResponseError as e:
        print("HTTP error from Service Bus admin client:", e)
        raise

if __name__ == "__main__":
    ensure_resources()
    print("Bootstrap complete for orders-topic.")
