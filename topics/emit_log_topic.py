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
    exchange="topic_logs", exchange_type=cast(ExchangeType, ExchangeType.topic)
)

routing_key = sys.argv[1] if len(sys.argv) > 1 else "anonymous.info"
message = " ".join(sys.argv[2:]) or "Hello RabbitMQ"

channel.basic_publish(exchange="topic_logs", routing_key=routing_key, body=message)


print(f" [x] Sent '{routing_key}:{message}'")
connection.close()
