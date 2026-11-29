"""Funções usadas por todos: acesso ao etcd (nomes) e ao RabbitMQ (mensagens)."""
import base64
import json
import os
import socket
import threading
import time

import pika
import requests

ETCD = os.environ.get("ETCD_URL", "http://localhost:23790")
RABBIT = os.environ.get("RABBIT_URL", "amqp://sd:sd@localhost:56720/%2F")

FILA_TAREFAS = "tarefas"            # fila persistente: coordenador -> workers
EXCHANGE_EVENTOS = "eventos"        # publicação/assinatura: mudanças de estado
FILA_ESTADOS = "estados"            # fila persistente que o coordenador líder consome
FINAIS = ("concluida", "falhou")


# ---------------- etcd (API JSON por HTTP) ----------------
def _b64(texto):
    return base64.b64encode(texto.encode()).decode()


def _etcd(caminho, corpo):
    r = requests.post(ETCD + "/v3/" + caminho, json=corpo, timeout=3)
    r.raise_for_status()
    return r.json()


def etcd_put(chave, valor, lease=None):
    corpo = {"key": _b64(chave), "value": _b64(json.dumps(valor))}
    if lease:
        corpo["lease"] = lease
    _etcd("kv/put", corpo)


def etcd_get(chave):
    kvs = _etcd("kv/range", {"key": _b64(chave)}).get("kvs")
    return json.loads(base64.b64decode(kvs[0]["value"])) if kvs else None


def etcd_lista(prefixo):
    fim = prefixo[:-1] + chr(ord(prefixo[-1]) + 1)
    kvs = _etcd("kv/range", {"key": _b64(prefixo), "range_end": _b64(fim)}).get("kvs", [])
    return {base64.b64decode(kv["key"]).decode()[len(prefixo):]: json.loads(base64.b64decode(kv["value"]))
            for kv in kvs}


def etcd_apaga(chave):
    _etcd("kv/deleterange", {"key": _b64(chave)})


def lease_novo(ttl):
    return _etcd("lease/grant", {"TTL": ttl})["ID"]


def lease_renova(lease):
    return int(_etcd("lease/keepalive", {"ID": lease}).get("result", {}).get("TTL", 0)) > 0


def etcd_cria_se_nao_existe(chave, valor, lease):
    """Transação atômica: só grava se a chave ainda não existir (usada na eleição)."""
    corpo = {
        "compare": [{"key": _b64(chave), "target": "CREATE", "result": "EQUAL", "create_revision": "0"}],
        "success": [{"request_put": {"key": _b64(chave), "value": _b64(json.dumps(valor)), "lease": lease}}],
    }
    return bool(_etcd("kv/txn", corpo).get("succeeded"))


def etcd_cria_tarefa(tarefa_id, registro, tarefa):
    chave = "/sd/tarefas/" + tarefa_id
    pendente = "/sd/publicacoes/" + tarefa_id
    corpo = {
        "compare": [{"key": _b64(chave), "target": "CREATE", "result": "EQUAL", "create_revision": "0"}],
        "success": [
            {"request_put": {"key": _b64(chave), "value": _b64(json.dumps(registro))}},
            {"request_put": {"key": _b64(pendente), "value": _b64(json.dumps(tarefa))}},
        ],
    }
    return bool(_etcd("kv/txn", corpo).get("succeeded"))


def registrar(chave, valor, ttl):
    """Registra o nó no serviço de nomes. Uma thread renova o lease; se o processo
    morrer, o lease expira em `ttl` segundos e a chave some sozinha."""
    def manter():
        lease = None
        while True:
            try:
                if lease is None or not lease_renova(lease):
                    lease = lease_novo(ttl)
                    etcd_put(chave, valor, lease)
                    print("registrado no etcd:", chave, flush=True)
            except requests.RequestException:
                lease = None
            time.sleep(ttl / 3)
    threading.Thread(target=manter, daemon=True).start()


# ---------------- RabbitMQ ----------------
def conectar_rabbit():
    params = pika.URLParameters(RABBIT)
    params.heartbeat = 0   # tarefas longas rodam no callback; a queda é detectada pelo TCP
    while True:
        try:
            con = pika.BlockingConnection(params)
            ch = con.channel()
            ch.exchange_declare(EXCHANGE_EVENTOS, "topic", durable=True)
            ch.queue_declare(FILA_TAREFAS, durable=True)
            ch.queue_declare(FILA_ESTADOS, durable=True)
            ch.queue_bind(FILA_ESTADOS, EXCHANGE_EVENTOS, "#")
            ch.confirm_delivery()
            return con, ch
        except (pika.exceptions.AMQPError, socket.gaierror) as e:
            print("esperando o RabbitMQ:", e, flush=True)
            time.sleep(2)


PERSISTENTE = pika.BasicProperties(delivery_mode=2)


def publicar_tarefa(ch, tarefa):
    ch.basic_publish("", FILA_TAREFAS, json.dumps(tarefa), PERSISTENTE, mandatory=True)


def publicar_evento(ch, tarefa_id, estado, **dados):
    evento = dict(dados, id=tarefa_id, estado=estado, hora=time.time())
    ch.basic_publish(EXCHANGE_EVENTOS, tarefa_id + "." + estado, json.dumps(evento), PERSISTENTE, mandatory=True)
