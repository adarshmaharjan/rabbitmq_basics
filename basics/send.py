import pika


RABBIT_MQ_USER = "admin"
RABBIT_MQ_PASS = "adminpass"
RABBIT_MQ_HOST = "localhost"
credentials = pika.PlainCredentials(RABBIT_MQ_USER, RABBIT_MQ_PASS)


connection = pika.BlockingConnection(
    pika.ConnectionParameters(RABBIT_MQ_HOST, credentials=credentials)
)


channel = connection.channel()

channel.queue_declare(queue="hello", durable=True)


channel.basic_publish(exchange="", routing_key="hello", body="Hello RabbitMQ")
print(" [x] Sent 'Hello RabbitMQ'")

connection.close()
