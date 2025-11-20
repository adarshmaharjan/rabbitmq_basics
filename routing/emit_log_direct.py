from typing import cast
import pika
import sys
from pika.exchange_type import ExchangeType

RABBIT_MQ_USER = "admin"
RABBIT_MQ_PASS = "adminpass"
RABBIT_MQ_HOST = "localhost"
credentials = pika.PlainCredentials(RABBIT_MQ_USER, RABBIT_MQ_PASS)


connection = pika.BlockingConnection(
    pika.ConnectionParameters(RABBIT_MQ_HOST, credentials=credentials)
)


channel = connection.channel()
channel.exchange_declare(
    exchange="direct_logs", exchange_type=cast(ExchangeType, ExchangeType.direct)
)

queue = channel.queue_declare(queue="", durable=True, exclusive=True)

message = " ".join(sys.argv[1:]) or "Hello RabbitMQ"

severity = sys.argv[1] if len(sys.argv) > 1 else "info"

i = 10
while i > 0:
    channel.basic_publish(
        exchange="direct_logs",
        routing_key=severity,
        body=f"{message} {i}",
        properties=pika.BasicProperties(
            delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE
        ),
    )
    print(f" [x] Sent 'Hello RabbitMQ' {i}")
    i -= 1


# channel.basic_publish(
#     exchange="logs",
#     routing_key="",
#     body=message,
#     properties=pika.BasicProperties(delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE),
# )
# print(" [x] Sent 'Hello RabbitMQ' ")

connection.close()
