import json
import threading
import time
from datetime import datetime, timezone
from bson import ObjectId
from pymongo import MongoClient
from common.config import (
    FILA_COMPRA_CONCLUIDA,
    FILA_EMAIL,
    FILA_PAGAMENTO,
    FILA_PAGAMENTO_DLQ,
    MONGO_COLLECTION_COMPRAS,
    MONGO_DB,
    MONGO_URI,
)
from common.rabbitmq import declare_topology, get_connection, publish_message


def conectar_mongo(retries=20, delay=2):
    last_error = None
    for _ in range(retries):
        try:
            client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
            client.admin.command("ping")
            return client
        except Exception as exc:
            last_error = exc
            time.sleep(delay)
    raise last_error


def atualizar_status_compra(colecao, compra_id, novo_status, detalhe=None):
    campos = {
        "status": novo_status,
        "atualizado_em": datetime.now(timezone.utc).isoformat(),
    }
    if detalhe:
        campos["detalhe_status"] = detalhe
    colecao.update_one({"_id": ObjectId(compra_id)}, {"$set": campos})
    print(
        f"[Gerenciador de Eventos] Compra {compra_id} atualizada para {novo_status}",
        flush=True,
    )


def consumir_compras_concluidas():
    mongo_client = conectar_mongo()
    colecao = mongo_client[MONGO_DB][MONGO_COLLECTION_COMPRAS]
    connection = get_connection()
    channel = connection.channel()
    declare_topology(channel)
    channel.basic_qos(prefetch_count=1)

    def callback(ch, method, properties, body):
        payload = json.loads(body.decode("utf-8"))
        compra_id = payload.get("compra_id")
        if compra_id:
            atualizar_status_compra(
                colecao,
                compra_id,
                "CONCLUIDA",
                "Pagamento aprovado, nota fiscal emitida e estoque atualizado",
            )
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=FILA_COMPRA_CONCLUIDA, on_message_callback=callback)
    print(
        f"[Gerenciador de Eventos] Consumindo {FILA_COMPRA_CONCLUIDA}",
        flush=True,
    )
    channel.start_consuming()


def consumir_pagamento_dlq():
    mongo_client = conectar_mongo()
    colecao = mongo_client[MONGO_DB][MONGO_COLLECTION_COMPRAS]
    connection = get_connection()
    channel = connection.channel()
    declare_topology(channel)
    channel.basic_qos(prefetch_count=1)

    def callback(ch, method, properties, body):
        payload = json.loads(body.decode("utf-8"))
        compra_id = payload.get("compra_id")
        valor = payload.get("valor_pagamento")
        if compra_id:
            atualizar_status_compra(
                colecao,
                compra_id,
                "ERRO_PAGAMENTO",
                f"Falha no pagamento detectada via DLQ (valor informado: {valor})",
            )
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=FILA_PAGAMENTO_DLQ, on_message_callback=callback)
    print(
        f"[Gerenciador de Eventos] Consumindo {FILA_PAGAMENTO_DLQ}",
        flush=True,
    )
    channel.start_consuming()


def monitorar_change_stream():
    mongo_client = conectar_mongo()
    colecao = mongo_client[MONGO_DB][MONGO_COLLECTION_COMPRAS]

    conn_init = get_connection()
    ch_init = conn_init.channel()
    declare_topology(ch_init)
    conn_init.close()

    print("[Gerenciador de Eventos] Monitorando Change Stream do MongoDB", flush=True)
    pipeline = [{"$match": {"operationType": "insert"}}]
    with colecao.watch(pipeline) as stream:
        for evento in stream:
            doc = evento["fullDocument"]
            compra_id = str(doc["_id"])
            cliente = doc.get("cliente", "Cliente")
            email = doc.get("email", "")
            itens = doc.get("itens", [])
            endereco = doc.get("endereco", {})
            valor_total = doc.get("valor_total", 0)
            valor_pagamento = doc.get("valor_pagamento", valor_total)
            dados_pagamento = doc.get("dados_pagamento", {})

            print(
                f"[Gerenciador de Eventos] Nova compra detectada no MongoDB: {compra_id}",
                flush=True,
            )

            email_confirmacao = {
                "tipo": "CONFIRMACAO_COMPRA",
                "compra_id": compra_id,
                "destinatario": email,
                "assunto": f"Confirmacao da compra #{compra_id}",
                "corpo": (
                    f"Ola {cliente}, recebemos seu pedido #{compra_id} "
                    f"com {len(itens)} item(ns) no valor total de R$ {valor_total:.2f}."
                ),
            }

            mensagem_pagamento = {
                "compra_id": compra_id,
                "cliente": cliente,
                "email": email,
                "itens": itens,
                "endereco": endereco,
                "valor_total": valor_total,
                "valor_pagamento": valor_pagamento,
                "dados_pagamento": dados_pagamento,
            }

            connection = get_connection()
            try:
                channel = connection.channel()
                declare_topology(channel)
                publish_message(channel, FILA_EMAIL, email_confirmacao)
                publish_message(channel, FILA_PAGAMENTO, mensagem_pagamento)
            finally:
                if connection.is_open:
                    connection.close()


if __name__ == "__main__":
    t_concluidas = threading.Thread(target=consumir_compras_concluidas, daemon=True)
    t_dlq = threading.Thread(target=consumir_pagamento_dlq, daemon=True)
    t_concluidas.start()
    t_dlq.start()
    monitorar_change_stream()
