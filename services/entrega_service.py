import json
import random
import string
from common.config import FILA_EMAIL, FILA_ENTREGA
from common.rabbitmq import declare_topology, get_connection, publish_message


def gerar_codigo_rastreio():
    letras = "".join(random.choices(string.ascii_uppercase, k=2))
    numeros = "".join(random.choices(string.digits, k=9))
    return f"{letras}{numeros}BR"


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
        endereco = payload.get("endereco", {})
        codigo_rastreio = gerar_codigo_rastreio()

        endereco_texto = (
            f"{endereco.get('logradouro', '')}, {endereco.get('numero', 'S/N')} - "
            f"{endereco.get('bairro', '')}, {endereco.get('cidade', '')}/{endereco.get('uf', '')} "
            f"(CEP {endereco.get('cep', '')})"
        )

        print(
            f"[Entrega Service] Produtos disponibilizados para entrega da compra {compra_id} - Rastreio: {codigo_rastreio}",
            flush=True,
        )

        publish_message(
            ch,
            FILA_EMAIL,
            {
                "tipo": "DADOS_ENTREGA",
                "compra_id": compra_id,
                "destinatario": email,
                "assunto": f"Pedido enviado - Compra #{compra_id}",
                "corpo": (
                    f"Ola {cliente}, seus produtos da compra #{compra_id} estao disponiveis para entrega. "
                    f"Codigo de rastreio: {codigo_rastreio}. Endereco: {endereco_texto}."
                ),
            },
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=FILA_ENTREGA, on_message_callback=callback)
    print(f"[Entrega Service] Consumindo {FILA_ENTREGA}", flush=True)
    channel.start_consuming()


if __name__ == "__main__":
    main()
