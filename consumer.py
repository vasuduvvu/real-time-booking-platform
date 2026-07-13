"""
Consumer: standalone worker process that subscribes to booking events
and processes them -- completely decoupled from the API process.

Run this as its own long-lived process, separate from `uvicorn main:app`:
    python consumer.py
"""

import json
import pika

RABBITMQ_HOST = "localhost"
EXCHANGE_NAME = "booking_events"
QUEUE_NAME = "booking_events_consumer"
ROUTING_PATTERNS = ["booking.*", "waitlist.*"]


def handle_event(routing_key: str, payload: dict):
    if routing_key == "booking.created":
        print(f"[CONSUMER] 📩 New booking #{payload['booking_id']} by user {payload['user_id']} "
              f"for slot {payload['slot_id']} -- (would send confirmation email here)")
    elif routing_key == "booking.cancelled":
        print(f"[CONSUMER] 🚫 Booking #{payload['booking_id']} cancelled by user {payload['user_id']} "
              f"-- (would update analytics / send cancellation email here)")
    elif routing_key == "waitlist.promoted":
        print(f"[CONSUMER] 🎉 User {payload['user_id']} promoted from waitlist into "
              f"booking #{payload['booking_id']} -- (would send 'you're in!' notification here)")
    else:
        print(f"[CONSUMER] Received unhandled event '{routing_key}': {payload}")


def main():
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
    channel = connection.channel()

    channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="topic", durable=True)
    channel.queue_declare(queue=QUEUE_NAME, durable=True)

    for pattern in ROUTING_PATTERNS:
        channel.queue_bind(exchange=EXCHANGE_NAME, queue=QUEUE_NAME, routing_key=pattern)

    def callback(ch, method, properties, body):
        payload = json.loads(body)
        handle_event(method.routing_key, payload)
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=QUEUE_NAME, on_message_callback=callback)

    print(f"[CONSUMER] Started. Listening for events matching {ROUTING_PATTERNS} on exchange '{EXCHANGE_NAME}'...")
    print("[CONSUMER] Press CTRL+C to stop.")
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        channel.stop_consuming()
        connection.close()


if __name__ == "__main__":
    main()
