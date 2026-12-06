import json
import uuid
from common.config import (
    FILA_EMAIL,
    FILA_ENTREGA,
    FILA_ESTOQUE,
    FILA_FISCAL,
    FILA_PAGAMENTO,
)
from common.rabbitmq import declare_topology, get_connection, publish_message


def main():
    connection = get_connection()
    channel = connection.channel()
    declare_topology(channel)
    channel.basic_qos(prefetch_count=1)

    def callback(ch, method, properties, body):
        payload = json.loads(body.decode("utf-8"))
        compra_id = payload.get("compra_id")
        email = payload.get("email", "")
        cliente = payload.get("cliente", "Cliente")
        valor = float(payload.get("valor_pagamento", payload.get("valor_total", 0)))

        if valor < 0:
            print(
                f"[Pagamento Service] Erro no pagamento da compra {compra_id}: valor negativo ({valor:.2f}). Enviando para DLQ.",
                flush=True,
            )
            publish_message(
                ch,
                FILA_EMAIL,
                {
                    "tipo": "RESULTADO_PAGAMENTO",
                    "compra_id": compra_id,
                    "destinatario": email,
                    "assunto": f"Pagamento recusado - Compra #{compra_id}",
                    "corpo": (
                        f"Ola {cliente}, o pagamento da compra #{compra_id} foi recusado "
                        f"pois o valor informado (R$ {valor:.2f}) e invalido."
                    ),
                },
            )
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            return

        transacao_id = str(uuid.uuid4())[:8].upper()
        print(
            f"[Pagamento Service] Pagamento aprovado para compra {compra_id} (Transacao {transacao_id}, R$ {valor:.2f})",
            flush=True,
        )

        payload_aprovado = dict(payload)
        payload_aprovado["transacao_id"] = transacao_id
        payload_aprovado["status_pagamento"] = "APROVADO"

        publish_message(
            ch,
            FILA_EMAIL,
            {
                "tipo": "RESULTADO_PAGAMENTO",
                "compra_id": compra_id,
                "destinatario": email,
                "assunto": f"Pagamento aprovado - Compra #{compra_id}",
                "corpo": (
                    f"Ola {cliente}, seu pagamento de R$ {valor:.2f} para a compra #{compra_id} "
                    f"foi aprovado. Codigo da transacao: {transacao_id}."
                ),
            },
        )
        publish_message(ch, FILA_FISCAL, payload_aprovado)
        publish_message(ch, FILA_ESTOQUE, payload_aprovado)
        publish_message(ch, FILA_ENTREGA, payload_aprovado)

        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=FILA_PAGAMENTO, on_message_callback=callback)
    print(f"[Pagamento Service] Consumindo {FILA_PAGAMENTO}", flush=True)
    channel.start_consuming()


if __name__ == "__main__":
    main()
