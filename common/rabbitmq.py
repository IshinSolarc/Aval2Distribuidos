import json
import time
import pika
from common.config import (
    DLX_PAGAMENTO,
    FILA_COMPRA_CONCLUIDA,
    FILA_EMAIL,
    FILA_ENTREGA,
    FILA_ESTOQUE,
    FILA_FISCAL,
    FILA_PAGAMENTO,
    FILA_PAGAMENTO_DLQ,
    RABBITMQ_HOST,
    RABBITMQ_PASS,
    RABBITMQ_PORT,
    RABBITMQ_USER,
)


def get_connection(retries=20, delay=2):
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        heartbeat=60,
    )
    last_error = None
    for _ in range(retries):
        try:
            return pika.BlockingConnection(parameters)
        except Exception as exc:
            last_error = exc
            time.sleep(delay)
    raise last_error


def declare_topology(channel):
    channel.exchange_declare(
        exchange=DLX_PAGAMENTO,
        exchange_type="direct",
        durable=True,
    )
    channel.queue_declare(queue=FILA_PAGAMENTO_DLQ, durable=True)
    channel.queue_bind(
        queue=FILA_PAGAMENTO_DLQ,
        exchange=DLX_PAGAMENTO,
        routing_key=FILA_PAGAMENTO_DLQ,
    )
    channel.queue_declare(
        queue=FILA_PAGAMENTO,
        durable=True,
        arguments={
            "x-dead-letter-exchange": DLX_PAGAMENTO,
            "x-dead-letter-routing-key": FILA_PAGAMENTO_DLQ,
        },
    )
    for queue_name in (
        FILA_EMAIL,
        FILA_FISCAL,
        FILA_ESTOQUE,
        FILA_ENTREGA,
        FILA_COMPRA_CONCLUIDA,
    ):
        channel.queue_declare(queue=queue_name, durable=True)


def publish_message(channel, queue_name, payload):
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    channel.basic_publish(
        exchange="",
        routing_key=queue_name,
        body=body,
        properties=pika.BasicProperties(
            delivery_mode=2,
            content_type="application/json",
        ),
    )
