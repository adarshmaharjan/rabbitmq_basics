import pika
from pika.adapters.blocking_connection import BlockingChannel
from pika.spec import Basic, BasicProperties
import os


def main() -> None:
    RABBIT_MQ_USER = "admin"
    RABBIT_MQ_PASS = "adminpass"
    RABBIT_MQ_HOST = "localhost"
    credentials = pika.PlainCredentials(RABBIT_MQ_USER, RABBIT_MQ_PASS)

    connection = pika.BlockingConnection(
        pika.ConnectionParameters(RABBIT_MQ_HOST, credentials=credentials)
    )

    channel = connection.channel()

    def callback(
        ch: BlockingChannel,
        method: Basic.Deliver,
        properties: BasicProperties,
        body: bytes,
    ):
        print(f" [x] Received {body}")

    channel.queue_declare("hello", durable=True)

    channel.basic_consume(queue="hello", auto_ack=True, on_message_callback=callback)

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
