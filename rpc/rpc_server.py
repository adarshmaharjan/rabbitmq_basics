import pika
from pika.adapters.blocking_connection import BlockingChannel
from pika.spec import Basic, BasicProperties

credentials = pika.PlainCredentials("admin", "adminpass")
connectionParams = pika.ConnectionParameters("localhost", credentials=credentials)
connection = pika.BlockingConnection(connectionParams)

channel = connection.channel()

channel.queue_declare(
    queue="rpc_queue",
)


def fib(n: int) -> int:
    if n == 0:
        return 0
    elif n == 1:
        return 1
    else:
        return fib(n - 1) + fib(n - 2)


def on_request(
    ch: BlockingChannel, method: Basic.Deliver, properties: BasicProperties, body: bytes
):
    n = int(body)
    print(f" [.] fib({n})")
    response = fib(n)
    if properties.reply_to is None:
        raise ValueError("reply_to property is None")

    ch.basic_publish(
        exchange="",
        routing_key=properties.reply_to,
        body=str(response),
        properties=pika.BasicProperties(correlation_id=properties.correlation_id),
    )

    if method.delivery_tag is None:
        raise ValueError("delivery_tag is None")

    ch.basic_ack(delivery_tag=method.delivery_tag)


channel.basic_qos(prefetch_count=1)
channel.basic_consume(queue="rpc_queue", on_message_callback=on_request)

print(" [x] Awaiting RPC requests")

channel.start_consuming()
