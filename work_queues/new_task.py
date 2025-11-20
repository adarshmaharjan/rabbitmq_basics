import pika
import sys

RABBIT_MQ_USER = "admin"
RABBIT_MQ_PASS = "adminpass"
RABBIT_MQ_HOST = "localhost"
credentials = pika.PlainCredentials(RABBIT_MQ_USER, RABBIT_MQ_PASS)


connection = pika.BlockingConnection(
    pika.ConnectionParameters(RABBIT_MQ_HOST, credentials=credentials)
)


channel = connection.channel()

queue = channel.queue_declare(queue="task_queue", durable=True)

message = "".join(sys.argv[1:]) or "Hello RabbitMQ"
i = 10


while i > 0:
    channel.basic_publish(
        exchange="",
        routing_key=queue.method.queue if queue.method.queue else "task_queue",
        body=f"{message} {i}",
        properties=pika.BasicProperties(
            delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE
        ),
    )
    print(f" [x] Sent 'Hello RabbitMQ' {i}")
    i -= 1


connection.close()
