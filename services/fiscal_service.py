import json
import random
from common.config import FILA_EMAIL, FILA_FISCAL
from common.rabbitmq import declare_topology, get_connection, publish_message


def main():
    connection = get_connection()
    channel = connection.channel()
    declare_topology(channel)
    channel.basic_qos(prefetch_count=1)

    def callback(ch, method, properties, body):
        payload = json.loads(body.decode("utf-8"))
        compra_id = payload.get("compra_id")
        cliente = payload.get("cliente", "Cliente")
        email = payload.get("email", "")
        valor = float(payload.get("valor_pagamento", payload.get("valor_total", 0)))
        numero_nf = random.randint(100000, 999999)
        chave_acesso = "".join(str(random.randint(0, 9)) for _ in range(44))

        print(
            f"[Fiscal Service] Nota Fiscal {numero_nf} emitida para compra {compra_id}",
            flush=True,
        )

        publish_message(
            ch,
            FILA_EMAIL,
            {
                "tipo": "NOTA_FISCAL",
                "compra_id": compra_id,
                "destinatario": email,
                "assunto": f"Nota Fiscal #{numero_nf} - Compra #{compra_id}",
                "corpo": (
                    f"Ola {cliente}, sua Nota Fiscal #{numero_nf} no valor de R$ {valor:.2f} "
                    f"foi emitida. Chave de acesso: {chave_acesso}."
                ),
            },
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=FILA_FISCAL, on_message_callback=callback)
    print(f"[Fiscal Service] Consumindo {FILA_FISCAL}", flush=True)
    channel.start_consuming()


if __name__ == "__main__":
    main()
