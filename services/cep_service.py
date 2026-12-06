import json
import re
from flask import Flask, jsonify
from common.config import CEP_SERVICE_PORT, ENDERECOS_JSON_PATH

app = Flask(__name__)


def normalizar_cep(cep):
    return re.sub(r"\D", "", str(cep))


def carregar_enderecos():
    with open(ENDERECOS_JSON_PATH, "r", encoding="utf-8") as arquivo:
        dados = json.load(arquivo)
    if isinstance(dados, dict):
        if "enderecos" in dados and isinstance(dados["enderecos"], list):
            return dados["enderecos"]
        return list(dados.values())
    return dados


ENDERECOS = carregar_enderecos()
ENDERECOS_POR_CEP = {
    normalizar_cep(item.get("cep", "")): item for item in ENDERECOS
}


@app.route("/ceps", methods=["GET"])
def listar_ceps():
    return jsonify(ENDERECOS)


@app.route("/cep/<cep>", methods=["GET"])
def buscar_cep(cep):
    chave = normalizar_cep(cep)
    endereco = ENDERECOS_POR_CEP.get(chave)
    if not endereco:
        return jsonify({"erro": "CEP nao encontrado"}), 404
    return jsonify(endereco)


if __name__ == "__main__":
    print(f"[CEP Service] Rodando na porta {CEP_SERVICE_PORT}", flush=True)
    app.run(host="0.0.0.0", port=CEP_SERVICE_PORT, debug=False)
