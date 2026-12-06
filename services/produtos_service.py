import json
import threading
from flask import Flask, jsonify
from common.config import (
    FILA_COMPRA_CONCLUIDA,
    FILA_ESTOQUE,
    PRODUTOS_JSON_PATH,
    PRODUTOS_SERVICE_PORT,
)
from common.rabbitmq import declare_topology, get_connection, publish_message

app = Flask(__name__)
estoque_lock = threading.Lock()


def carregar_produtos():
    with open(PRODUTOS_JSON_PATH, "r", encoding="utf-8") as arquivo:
        dados = json.load(arquivo)
    if isinstance(dados, dict) and "produtos" in dados:
        return dados["produtos"]
    return dados


PRODUTOS = carregar_produtos()


def baixar_estoque(itens):
    atualizados = []
    with estoque_lock:
        for item in itens:
            produto_id = int(item.get("produto_id"))
            quantidade = int(item.get("quantidade", 1))
            for produto in PRODUTOS:
                if int(produto.get("id")) == produto_id:
                    estoque_atual = int(produto.get("estoque", 0))
                    novo_estoque = max(0, estoque_atual - quantidade)
                    produto["estoque"] = novo_estoque
                    atualizados.append(
                        {
                            "produto_id": produto_id,
                            "nome": produto.get("nome"),
                            "quantidade_baixada": quantidade,
                            "estoque_restante": novo_estoque,
                        }
                    )
                    break
    return atualizados


def consumir_fila_estoque():
    connection = get_connection()
    channel = connection.channel()
    declare_topology(channel)
    channel.basic_qos(prefetch_count=1)

    def callback(ch, method, properties, body):
        payload = json.loads(body.decode("utf-8"))
        compra_id = payload.get("compra_id")
        itens = payload.get("itens", [])
        atualizados = baixar_estoque(itens)
        print(
            f"[Produtos Service] Estoque baixado para compra {compra_id}: {atualizados}",
            flush=True,
        )
        mensagem_concluida = {
            "compra_id": compra_id,
            "status": "CONCLUIDA",
            "itens_atualizados": atualizados,
        }
        publish_message(ch, FILA_COMPRA_CONCLUIDA, mensagem_concluida)
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=FILA_ESTOQUE, on_message_callback=callback)
    print(f"[Produtos Service] Consumindo {FILA_ESTOQUE}", flush=True)
    channel.start_consuming()


@app.route("/produtos", methods=["GET"])
def listar_produtos():
    with estoque_lock:
        return jsonify(list(PRODUTOS))


@app.route("/produtos/<int:produto_id>", methods=["GET"])
def obter_produto(produto_id):
    with estoque_lock:
        for produto in PRODUTOS:
            if int(produto.get("id")) == produto_id:
                return jsonify(produto)
    return jsonify({"erro": "Produto nao encontrado"}), 404


if __name__ == "__main__":
    thread_consumidor = threading.Thread(target=consumir_fila_estoque, daemon=True)
    thread_consumidor.start()
    print(f"[Produtos Service] Rodando na porta {PRODUTOS_SERVICE_PORT}", flush=True)
    app.run(host="0.0.0.0", port=PRODUTOS_SERVICE_PORT, debug=False, use_reloader=False)
