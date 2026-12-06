from datetime import datetime, timezone
import requests
from flask import Flask, jsonify, render_template, request
from pymongo import DESCENDING, MongoClient
from common.config import (
    CEP_SERVICE_URL,
    LOJA_WEB_PORT,
    MONGO_COLLECTION_COMPRAS,
    MONGO_DB,
    MONGO_URI,
    PRODUTOS_SERVICE_URL,
)

app = Flask(__name__)


def obter_colecao_compras():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    return client[MONGO_DB][MONGO_COLLECTION_COMPRAS]


@app.route("/", methods=["GET"])
def index():
    return render_template("index.html")


@app.route("/api/produtos", methods=["GET"])
def api_produtos():
    try:
        resposta = requests.get(f"{PRODUTOS_SERVICE_URL}/produtos", timeout=5)
        return jsonify(resposta.json()), resposta.status_code
    except requests.RequestException as exc:
        return jsonify({"erro": f"Erro ao consultar Produtos Service: {exc}"}), 502


@app.route("/api/cep/<cep>", methods=["GET"])
def api_cep(cep):
    try:
        resposta = requests.get(f"{CEP_SERVICE_URL}/cep/{cep}", timeout=5)
        return jsonify(resposta.json()), resposta.status_code
    except requests.RequestException as exc:
        return jsonify({"erro": f"Erro ao consultar CEP Service: {exc}"}), 502


@app.route("/api/compras", methods=["GET"])
def listar_compras():
    colecao = obter_colecao_compras()
    documentos = list(colecao.find().sort("criado_em", DESCENDING).limit(20))
    compras = []
    for doc in documentos:
        doc["_id"] = str(doc["_id"])
        compras.append(doc)
    return jsonify(compras)


@app.route("/api/compras", methods=["POST"])
def criar_compra():
    dados = request.get_json(silent=True) or {}
    itens = dados.get("itens", [])
    if not itens:
        return jsonify({"erro": "Selecione ao menos um produto"}), 400

    valor_total = sum(
        float(item.get("preco", 0)) * int(item.get("quantidade", 1))
        for item in itens
    )
    valor_pagamento_raw = dados.get("valor_pagamento")
    if valor_pagamento_raw is None or valor_pagamento_raw == "":
        valor_pagamento = valor_total
    else:
        valor_pagamento = float(valor_pagamento_raw)

    documento = {
        "cliente": dados.get("cliente", "Cliente"),
        "email": dados.get("email", ""),
        "endereco": dados.get("endereco", {}),
        "dados_pagamento": dados.get("dados_pagamento", {}),
        "itens": itens,
        "valor_total": round(valor_total, 2),
        "valor_pagamento": round(valor_pagamento, 2),
        "status": "PENDENTE",
        "detalhe_status": "Compra registrada na Loja Web Legado",
        "criado_em": datetime.now(timezone.utc).isoformat(),
        "atualizado_em": datetime.now(timezone.utc).isoformat(),
    }

    colecao = obter_colecao_compras()
    resultado = colecao.insert_one(documento)
    documento["_id"] = str(resultado.inserted_id)
    print(f"[Loja Web Legado] Compra salva no MongoDB: {documento['_id']}", flush=True)
    return jsonify(documento), 201


if __name__ == "__main__":
    print(f"[Loja Web Legado] Rodando em http://localhost:{LOJA_WEB_PORT}", flush=True)
    app.run(host="0.0.0.0", port=LOJA_WEB_PORT, debug=False, use_reloader=False)
