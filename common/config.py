import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
PRODUTOS_JSON_PATH = DATA_DIR / "produtos.json"
ENDERECOS_JSON_PATH = DATA_DIR / "enderecos.json"

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "guest")

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/?replicaSet=rs0")
MONGO_DB = os.getenv("MONGO_DB", "ecommerce")
MONGO_COLLECTION_COMPRAS = "compras"

DLX_PAGAMENTO = "dlx.pagamento"

FILA_EMAIL = "fila.email"
FILA_PAGAMENTO = "fila.pagamento"
FILA_PAGAMENTO_DLQ = "fila.pagamento.dlq"
FILA_FISCAL = "fila.fiscal"
FILA_ESTOQUE = "fila.estoque"
FILA_ENTREGA = "fila.entrega"
FILA_COMPRA_CONCLUIDA = "fila.compra.concluida"

LOJA_WEB_PORT = int(os.getenv("LOJA_WEB_PORT", "8000"))
CEP_SERVICE_PORT = int(os.getenv("CEP_SERVICE_PORT", "5001"))
PRODUTOS_SERVICE_PORT = int(os.getenv("PRODUTOS_SERVICE_PORT", "5002"))

CEP_SERVICE_URL = os.getenv("CEP_SERVICE_URL", f"http://localhost:{CEP_SERVICE_PORT}")
PRODUTOS_SERVICE_URL = os.getenv("PRODUTOS_SERVICE_URL", f"http://localhost:{PRODUTOS_SERVICE_PORT}")
