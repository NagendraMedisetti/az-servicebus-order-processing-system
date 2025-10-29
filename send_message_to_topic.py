# send_message_to_topic.py
"""
FastAPI wrapper to publish OrderCreated events to Azure Service Bus topic 'orders-topic'.
"""

import os
import json
import uuid
import logging
from typing import List, Dict, Any
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, EmailStr
from azure.servicebus import ServiceBusClient, ServiceBusMessage
from azure.servicebus.management import ServiceBusAdministrationClient
from azure.core.exceptions import ResourceNotFoundError
from dotenv import load_dotenv
LOG = logging.getLogger("order-fastapi")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

# --- Configuration ---
SERVICE_BUS_CONNECTION_STR = os.getenv("SERVICE_BUS_CONNECTION_STR")
TOPIC_NAME = os.getenv("TOPIC_NAME", "orderprocessingsystem")

SUBS_TO_CHECK = [
    os.getenv("SUB_INVENTORY", "inventory"),
    os.getenv("SUB_PAYMENT", "payment"),
    os.getenv("SUB_SHIPPING", "shipping"),
    os.getenv("SUB_NOTIFIER", "notifier"),
]

def get_sb_client() -> ServiceBusClient:
    return ServiceBusClient.from_connection_string(SERVICE_BUS_CONNECTION_STR)

def get_admin_client() -> ServiceBusAdministrationClient:
    return ServiceBusAdministrationClient.from_connection_string(SERVICE_BUS_CONNECTION_STR)

# --- Models ---
class Item(BaseModel):
    sku: str
    qty: int
    price: float

class Order(BaseModel):
    order_id: str
    customer_email: EmailStr
    items: List[Item]
    total: float

# --- App ---
app = FastAPI(title="Order Publisher - Azure Service Bus")

@app.on_event("startup")
def startup_check():
    try:
        admin = get_admin_client()
        admin.get_topic(TOPIC_NAME)
        LOG.info("Topic verified: %s", TOPIC_NAME)
    except ResourceNotFoundError:
        LOG.warning("Topic %s not found.", TOPIC_NAME)
    except Exception as e:
        LOG.warning("Startup topic check failed: %s", e)

@app.post("/place-order")
def place_order(order: Order):
    payload: Dict[str, Any] = {
        "messageType": "OrderCreated",
        "orderId": order.order_id,
        "customerEmail": order.customer_email,
        "items": [it.dict() for it in order.items],
        "total": order.total,
    }

    message_id = order.order_id or str(uuid.uuid4())
    msg = ServiceBusMessage(
        json.dumps(payload),
        message_id=message_id,
        session_id=order.order_id,
        application_properties={"messageType": "OrderCreated"},
    )

    try:
        sb = get_sb_client()
        with sb:
            sender = sb.get_topic_sender(topic_name=TOPIC_NAME)
            with sender:
                sender.send_messages(msg)
        LOG.info("Sent OrderCreated message %s to topic %s", message_id, TOPIC_NAME)
        return {"status": "sent", "topic": TOPIC_NAME, "order_id": order.order_id}
    except Exception as e:
        LOG.exception("Failed to send message: %s", e)
        raise HTTPException(status_code=500, detail=f"Send failed: {e}")

@app.get("/subs-status")
def subs_status():
    try:
        admin = get_admin_client()
        admin.get_topic(TOPIC_NAME)
        result = {}
        for sub in SUBS_TO_CHECK:
            try:
                runtime = admin.get_subscription_runtime_properties(TOPIC_NAME, sub)
                result[sub] = {
                    "active_messages": runtime.active_message_count,
                    "dead_letter_messages": runtime.dead_letter_message_count,
                }
            except Exception as e:
                result[sub] = {"error": str(e)}
        return {"topic": TOPIC_NAME, "subscriptions": result}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Status check failed: {e}")
