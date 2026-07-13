"""
Event publisher: publishes booking lifecycle events to RabbitMQ.
"""

import json
import pika

RABBITMQ_HOST = "localhost"
EXCHANGE_NAME = "booking_events"


def _get_channel():
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
    channel = connection.channel()
    channel.exchange_declare(exchange=EXCHANGE_NAME, exchange_type="topic", durable=True)
    return connection, channel


def publish_event(routing_key: str, payload: dict):
    connection, channel = _get_channel()
    try:
        channel.basic_publish(
            exchange=EXCHANGE_NAME,
            routing_key=routing_key,
            body=json.dumps(payload, default=str),
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type="application/json",
            ),
        )
    finally:
        connection.close()
