import random
import pika
from pika.adapters.blocking_connection import BlockingChannel
from pika.spec import Basic, BasicProperties
import os
import time


def callback(
    ch: BlockingChannel,
    method: Basic.Deliver,
    properties: BasicProperties,
    body: bytes,
):
    print(f" [x] Received {body.decode()}")
    time.sleep(random.randint(1, 10))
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

    result = channel.queue_declare("", durable=True, exclusive=True)
    queue_name = result.method.queue
    if queue_name is None:
        raise ValueError("Queue name is None")
    channel.queue_bind(exchange="logs", queue=queue_name)
    channel.basic_consume(queue=queue_name, on_message_callback=callback)

    print(" [*] Waiting for messages. To exit press CTRL+C")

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
