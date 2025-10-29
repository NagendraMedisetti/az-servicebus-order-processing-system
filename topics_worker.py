# worker_topics.py
"""
Worker that listens to subscriptions under TOPIC_NAME and writes order
processing logs to a local file instead of sending emails.

Run this before/after publishing; make sure subscriptions exist.
"""

import os, time, json, threading, logging
from azure.servicebus import ServiceBusClient, ServiceBusReceiveMode

# ---------- Config ----------
SERVICE_BUS_CONNECTION_STR = os.getenv("SERVICE_BUS_CONNECTION_STR")
TOPIC_NAME = os.getenv("TOPIC_NAME", "orderprocessingsystem")

# subscription names (one worker thread per subscription)
SUBSCRIPTIONS = {
    "inventory": os.getenv("SUB_INVENTORY", "inventory"),
    "payment": os.getenv("SUB_PAYMENT", "payment"),
    "shipping": os.getenv("SUB_SHIPPING", "shipping"),
    "notifier": os.getenv("SUB_NOTIFIER", "notifier"),
}

MAX_DLQ = int(os.getenv("MAX_DLQ_COUNT", "5"))

# ---------- Logging ----------
LOG_FILE = "order_processing.log"
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("topic-worker")

# ---------- Worker per subscription ----------
def subscription_worker(subscription_name: str, team_key: str):
    if not SERVICE_BUS_CONNECTION_STR:
        raise RuntimeError("SERVICE_BUS_CONNECTION_STR not set")

    client = ServiceBusClient.from_connection_string(SERVICE_BUS_CONNECTION_STR, logging_enable=False)
    logger.info("Starting worker for subscription='%s' (team=%s)", subscription_name, team_key)

    with client:
        receiver = client.get_subscription_receiver(
            topic_name=TOPIC_NAME,
            subscription_name=subscription_name,
            receive_mode=ServiceBusReceiveMode.PEEK_LOCK,
            max_wait_time=10
        )

        with receiver:
            while True:
                try:
                    messages = receiver.receive_messages(max_message_count=5, max_wait_time=5)
                    if not messages:
                        time.sleep(1)
                        continue

                    for msg in messages:
                        try:
                            mid = getattr(msg, "message_id", "<no-id>")
                            logger.info("Sub=%s got message id=%s delivery_count=%s",
                                        subscription_name, mid, getattr(msg, "delivery_count", 0))

                            # parse message body
                            try:
                                parts = list(msg.body)
                                raw = b"".join(
                                    [p if isinstance(p, (bytes, bytearray)) else str(p).encode() for p in parts]
                                )
                                payload = json.loads(raw.decode("utf-8"))
                            except Exception:
                                payload = json.loads(str(msg))

                            order_id = payload.get("order_id", "UNKNOWN")
                            total = payload.get("total", 0)
                            customer_email = payload.get("customer_email", "N/A")
                            items = payload.get("items", [])

                            # Log message to file instead of sending email
                            log_entry = f"[{team_key.upper()}] OrderID={order_id} | Total={total} | Customer={customer_email} | Items={items}"
                            logger.info(log_entry)

                            # Complete message
                            receiver.complete_message(msg)
                            logger.info("Completed message id=%s on sub=%s", mid, subscription_name)

                        except Exception as process_exc:
                            logger.exception("Processing error on sub %s: %s", subscription_name, process_exc)
                            try:
                                receiver.abandon_message(msg)
                            except Exception:
                                try:
                                    receiver.dead_letter_message(msg, reason="ProcessingError", error_description=str(process_exc))
                                except Exception:
                                    logger.exception("Failed to dead-letter message")

                except Exception as loop_exc:
                    logger.exception("Receiver loop error for sub %s: %s", subscription_name, loop_exc)
                    time.sleep(5)

# ---------- Entrypoint ----------
if __name__ == "__main__":
    threads = []
    for team_key, sub in SUBSCRIPTIONS.items():
        t = threading.Thread(target=subscription_worker, args=(sub, team_key), daemon=True)
        t.start()
        threads.append(t)
        logger.info("Started worker thread for subscription=%s (team=%s)", sub, team_key)

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("Worker stopped by user")
