import random
import sys
from typing import cast
import pika
from pika.adapters.blocking_connection import BlockingChannel
from pika.spec import Basic, BasicProperties
from pika.exchange_type import ExchangeType
import os
import time


def callback(
    ch: BlockingChannel,
    method: Basic.Deliver,
    properties: BasicProperties,
    body: bytes,
):
    print(f" [x] {method.routing_key}:{body}")
    time.sleep(random.randint(1, 5))
    print(" [x]  Done")

    # ! Important
    if method.delivery_tag is not None:
        ch.basic_ack(delivery_tag=method.delivery_tag)


def main() -> None:
    RABBIT_MQ_USER = "admin"
    RABBIT_MQ_PASS = "adminpass"
    RABBIT_MQ_HOST = "localhost"
    credentials = pika.PlainCredentials(RABBIT_MQ_USER, RABBIT_MQ_PASS)

    connection = pika.BlockingConnection(
        pika.ConnectionParameters(RABBIT_MQ_HOST, credentials=credentials)
    )

    channel = connection.channel()

    channel.exchange_declare(
        exchange="topic_logs", exchange_type=cast(ExchangeType, ExchangeType.topic)
    )

    result = channel.queue_declare(queue="", exclusive=True)

    queue_name = result.method.queue
    if queue_name is None:
        raise ValueError("Queue name is None")

    binding_keys = sys.argv[1:]

    if not binding_keys:
        sys.stderr.write("Usage: %s [binding_key]...\n" % sys.argv[0])
        sys.exit(1)

    for binding_key in binding_keys:
        channel.queue_bind(
            exchange="topic_logs", queue=queue_name, routing_key=binding_key
        )

    print(" [*] Waiting for logs. To exit press CTRL+C")

    channel.basic_consume(
        queue=queue_name, on_message_callback=callback, auto_ack=False
    )
    channel.start_consuming()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Interrupted")
        try:
            exit(0)
        except SystemExit:
            os._exit(0)
