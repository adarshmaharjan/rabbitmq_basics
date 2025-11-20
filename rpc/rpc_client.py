import pika

from pika.adapters.blocking_connection import BlockingChannel
from pika.spec import Basic, BasicProperties
from uuid import uuid4


class FibonacciClient:
    def __init__(self) -> None:
        credentials = pika.PlainCredentials("admin", "adminpass")
        connection_params = pika.ConnectionParameters(
            "localhost", credentials=credentials
        )
        self.connection = pika.BlockingConnection(connection_params)
        self.channel = self.connection.channel()

        result = self.channel.queue_declare(queue="", exclusive=True)
        self.callback_queue = result.method.queue
        self.channel.basic_consume(
            queue=self.callback_queue,
            on_message_callback=self.on_response,
            auto_ack=True,
        )

        self.response = None
        self.corr_id = None

    def on_response(
        self,
        ch: BlockingChannel,
        method: Basic.Deliver,
        properties: BasicProperties,
        body: bytes,
    ) -> None:
        if self.corr_id == properties.correlation_id:
            self.response = body

    def call(self, n: int) -> int:
        self.response = None
        self.corr_id = str(uuid4())
        self.channel.basic_publish(
            exchange="",
            routing_key="rpc_queue",
            body=str(n),
            properties=pika.BasicProperties(
                reply_to=self.callback_queue,
                correlation_id=self.corr_id,
            ),
        )

        while self.response is None:
            self.connection.process_data_events(time_limit=0)

        return int(self.response)


def test(n: int) -> None:
    fibonacci_rpc = FibonacciClient()
    print(f" [x] Requesting fib({n})")
    response = fibonacci_rpc.call(n)
    print(f" [.] Got {response}")


i = 10
while i > 0:
    test(i * 4)
    i -= 1
