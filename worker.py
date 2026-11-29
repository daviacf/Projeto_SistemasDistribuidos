"""Worker: registra-se no etcd, pega tarefas da fila e as executa.

O código recebido roda em outro processo Python isolado (sandbox.py). A cada
checkpoint o progresso é salvo no etcd. O worker só confirma (ack) a mensagem
no fim: se ele morrer no meio, o RabbitMQ devolve a tarefa à fila e outro
worker continua do último checkpoint (migração).
"""
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

import pika
import requests

from comum import (FILA_TAREFAS, FINAIS, conectar_rabbit, etcd_apaga, etcd_get, etcd_lista, etcd_put,
                   publicar_evento, publicar_tarefa, registrar)

VIRT = os.environ.get("VIRT", "vm-de-processo")
ARQ = platform.machine().lower()
NOME = os.environ.get("NOME") or "executor-%s-%s-%s" % (
    platform.system().lower(), ARQ, uuid.uuid4().hex[:4])
SANDBOX = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sandbox.py")
LIMITE_CARGA = float(os.environ.get("LIMITE_CARGA", "3"))
TEM_BC = shutil.which("bc") is not None


def bc(expressao):
    """Wrapper: transforma o programa legado `bc` em um serviço do MiniGrid."""
    p = subprocess.run(["bc", "-l"], input=expressao + "\n", capture_output=True, text=True, timeout=60)
    if p.returncode != 0 or p.stderr:
        raise RuntimeError("bc: " + p.stderr.strip())
    return p.stdout.replace("\\\n", "").strip()


def deve_sair(tid):
    """Migra se alguém pediu (/sd/migrar/<id>) ou se a máquina estiver sobrecarregada."""
    if etcd_get("/sd/migrar/" + tid):
        etcd_apaga("/sd/migrar/" + tid)
        return "pedido manual"
    if hasattr(os, "getloadavg") and os.getloadavg()[0] / os.cpu_count() > LIMITE_CARGA:
        return "sobrecarga"
    return None


def executar_codigo(tarefa, estado):
    """Roda o código no sandbox. Devolve ('ok', resultado), ('erro', msg) ou ('migrar', motivo)."""
    p = subprocess.Popen([sys.executable, "-I", SANDBOX], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                         text=True, cwd=tempfile.mkdtemp())
    p.stdin.write(json.dumps({"codigo": tarefa["codigo"], "entrada": tarefa["entrada"], "estado": estado}))
    p.stdin.close()
    saida = ("erro", "o sandbox terminou sem resposta")
    try:
        for linha in p.stdout:
            tipo, dado = linha.split(" ", 1)
            dado = json.loads(dado)
            if tipo == "CHECKPOINT":
                etcd_put("/sd/checkpoints/" + tarefa["id"], {"estado": dado, "worker": NOME})
                motivo = deve_sair(tarefa["id"])
                if motivo:
                    return ("migrar", motivo)
            elif tipo == "RESULTADO":
                saida = ("ok", dado)
            elif tipo == "ERRO":
                saida = ("erro", dado)
        p.wait()
    finally:
        if p.poll() is None:
            p.kill()
            p.wait()
    return saida


def ao_receber(ch, metodo, _props, corpo):
    tarefa = json.loads(corpo)
    tid = tarefa["id"]
    registro = etcd_get("/sd/tarefas/" + tid)
    if registro and registro.get("estado") in FINAIS:
        ch.basic_ack(metodo.delivery_tag)
        return

    # Devolve à fila para outro worker pegar se: a tarefa saiu daqui por
    # sobrecarga, ou ela pede o programa bc e esta máquina não o tem (ex.: Windows).
    sem_bc = tarefa.get("bc") and not TEM_BC
    if (sem_bc or tarefa.get("evitar") == NOME) and len(etcd_lista("/sd/workers/")) > 1:
        time.sleep(1)
        publicar_tarefa(ch, tarefa)
        ch.basic_ack(metodo.delivery_tag)
        return

    ck = etcd_get("/sd/checkpoints/" + tid)
    if metodo.redelivered or tarefa.get("evitar") or (ck and ck["worker"] != NOME):
        origem = (ck or {}).get("worker") or tarefa.get("evitar")
        publicar_evento(ch, tid, "migrada", de=origem, para=NOME, worker=NOME, arquitetura=ARQ)
        print("tarefa", tid, "MIGRADA de", origem, "para", NOME, flush=True)
    publicar_evento(ch, tid, "em_execucao", worker=NOME, arquitetura=ARQ, virtualizacao=VIRT)

    try:
        if tarefa.get("bc"):
            tipo, valor = "ok", bc(tarefa["bc"])
        else:
            tipo, valor = executar_codigo(tarefa, (ck or {}).get("estado"))
    except (pika.exceptions.AMQPError, requests.RequestException):
        raise
    except Exception as e:  # noqa: BLE001
        tipo, valor = "erro", str(e)

    if tipo == "migrar":
        tarefa["evitar"] = NOME
        publicar_tarefa(ch, tarefa)
        print("tarefa", tid, "devolvida à fila:", valor, flush=True)
    else:
        if tipo == "ok":
            publicar_evento(ch, tid, "concluida", resultado=valor, worker=NOME, arquitetura=ARQ)
        else:
            publicar_evento(ch, tid, "falhou", erro=valor, worker=NOME, arquitetura=ARQ)
        etcd_apaga("/sd/checkpoints/" + tid)
    ch.basic_ack(metodo.delivery_tag)   # só agora a tarefa sai de vez da fila


if __name__ == "__main__":
    registrar("/sd/workers/" + NOME, {"nome": NOME, "arquitetura": ARQ, "virtualizacao": VIRT}, 10)
    while True:   # se o RabbitMQ reiniciar, reconecta e continua
        con = None
        try:
            con, ch = conectar_rabbit()
            ch.basic_qos(prefetch_count=1)          # uma tarefa por vez
            ch.basic_consume(FILA_TAREFAS, ao_receber)
            print("worker", NOME, "esperando tarefas...", flush=True)
            ch.start_consuming()
        except (pika.exceptions.AMQPError, requests.RequestException) as e:
            print("falha na comunicação com RabbitMQ ou etcd:", e, flush=True)
            time.sleep(2)
        finally:
            if con and con.is_open:
                try:
                    con.close()
                except (pika.exceptions.AMQPError, OSError) as e:
                    print("fechamento da conexão RabbitMQ:", e, flush=True)
