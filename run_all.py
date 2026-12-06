import os
import signal
import subprocess
import sys
import time

MODULOS = [
    "services.cep_service",
    "services.produtos_service",
    "services.email_service",
    "services.fiscal_service",
    "services.entrega_service",
    "services.pagamento_service",
    "services.gerenciador_eventos",
    "loja_web.app",
]


def main():
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    processos = []

    def encerrar(signum=None, frame=None):
        for proc in processos:
            if proc.poll() is None:
                proc.terminate()
        for proc in processos:
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
        sys.exit(0)

    signal.signal(signal.SIGINT, encerrar)
    signal.signal(signal.SIGTERM, encerrar)

    for modulo in MODULOS:
        proc = subprocess.Popen(
            [sys.executable, "-m", modulo],
            env=env,
        )
        processos.append(proc)
        time.sleep(0.5)

    print("Todos os servicos iniciados. Acesse http://localhost:8000", flush=True)
    print("Painel RabbitMQ: http://localhost:15672 (guest/guest)", flush=True)

    try:
        while True:
            for proc in processos:
                if proc.poll() is not None:
                    encerrar()
            time.sleep(1)
    except KeyboardInterrupt:
        encerrar()


if __name__ == "__main__":
    main()
