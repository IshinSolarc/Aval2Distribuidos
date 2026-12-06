import json
from datetime import datetime, timezone
from common.config import FILA_EMAIL
from common.rabbitmq import declare_topology, get_connection


def main():
    connection = get_connection()
    channel = connection.channel()
    declare_topology(channel)
    channel.basic_qos(prefetch_count=1)

    def callback(ch, method, properties, body):
        payload = json.loads(body.decode("utf-8"))
        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        print(
            f"[Email Service] [{timestamp}] Tipo={payload.get('tipo')} | "
            f"Para={payload.get('destinatario')} | "
            f"Assunto={payload.get('assunto')} | "
            f"Mensagem={payload.get('corpo')}",
            flush=True,
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=FILA_EMAIL, on_message_callback=callback)
    print(f"[Email Service] Consumindo {FILA_EMAIL}", flush=True)
    channel.start_consuming()


if __name__ == "__main__":
    main()
