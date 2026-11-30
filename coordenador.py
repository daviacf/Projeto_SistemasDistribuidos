"""Coordenador (API REST). Rodam 2 réplicas; só a líder aceita novas tarefas.

    POST /tarefas              submete (devolve o id na hora -> assíncrona)
    GET  /tarefas              lista
    GET  /tarefas/{id}         consulta estado e resultado
    POST /tarefas/{id}/migrar  pede a migração de uma tarefa em execução
    GET  /cluster              líder e workers registrados
    GET  /                     interface HTML (painel.html)
"""
import os
import threading
import time
import uuid
import json
from typing import Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel
import pika
import requests

from comum import (FILA_ESTADOS, FINAIS, conectar_rabbit, etcd_apaga, etcd_cria_se_nao_existe,
                   etcd_cria_tarefa, etcd_get, etcd_lista, etcd_put, lease_novo, lease_renova,
                   publicar_evento, publicar_tarefa, registrar)

NOME = os.environ.get("NOME", "coordenador-api-local")
URL = os.environ.get("URL_PUBLICA", "http://localhost:9001")
eu_sou_lider = False


# ---------------- Eleição de líder (etcd) ----------------
def eleicao():
    """Quem conseguir criar /sd/lider (presa a um lease de 5 s) é o líder."""
    global eu_sou_lider
    lease = None
    while True:
        try:
            if eu_sou_lider:
                eu_sou_lider = lease_renova(lease)
            else:
                lease = lease_novo(5)
                eu_sou_lider = etcd_cria_se_nao_existe("/sd/lider", {"nome": NOME, "url": URL}, lease)
                if eu_sou_lider:
                    print(NOME, "ELEITO LÍDER", flush=True)
        except Exception:  # sem etcd, ninguém pode se achar líder
            eu_sou_lider = False
        time.sleep(1)


# ---------------- Líder: aplica os eventos no registro da tarefa ----------------
def atualizar_estados():
    while True:
        if not eu_sou_lider:
            time.sleep(1)
            continue
        con = None
        try:
            con, ch = conectar_rabbit()
            for metodo, _, corpo in ch.consume(FILA_ESTADOS, inactivity_timeout=1):
                if not eu_sou_lider:
                    break
                if metodo is None:
                    continue
                ev = json.loads(corpo)
                t = etcd_get("/sd/tarefas/" + ev["id"]) or {"id": ev["id"], "historico": []}
                if t.get("estado") not in FINAIS:
                    if ev["estado"] == "recebida" and t.get("estado") not in (None, "recebida"):
                        ch.basic_ack(metodo.delivery_tag)
                        continue
                    t["estado"] = ev["estado"]
                    for campo in ("worker", "arquitetura", "resultado", "erro"):
                        if campo in ev:
                            t[campo] = ev[campo]
                    t["historico"].append({k: v for k, v in ev.items() if k not in ("id", "resultado")})
                    etcd_put("/sd/tarefas/" + ev["id"], t)
                ch.basic_ack(metodo.delivery_tag)
        except Exception as e:  # RabbitMQ ou etcd caiu: espera e reconecta
            print("fila de estados:", e, flush=True)
            time.sleep(2)
        finally:
            if con and con.is_open:
                try:
                    con.close()
                except (pika.exceptions.AMQPError, OSError) as e:
                    print("fechamento da fila de estados:", e, flush=True)


def despachar_pendentes():
    pendentes = etcd_lista("/sd/publicacoes/")
    if not pendentes or not eu_sou_lider:
        return
    con, ch = conectar_rabbit()
    try:
        for tid, tarefa in pendentes.items():
            if not eu_sou_lider:
                break
            publicar_evento(ch, tid, "recebida", coordenador=NOME)
            publicar_tarefa(ch, tarefa)
            etcd_apaga("/sd/publicacoes/" + tid)
    finally:
        if con.is_open:
            con.close()


def publicar_pendentes():
    while True:
        if eu_sou_lider:
            try:
                despachar_pendentes()
            except (pika.exceptions.AMQPError, requests.RequestException) as e:
                print("publicações pendentes:", e, flush=True)
        time.sleep(1)


app = FastAPI(title="MiniGrid simples")
# a página aberta em uma réplica pode enviar tarefas para a outra (a líder)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.get("/")
def painel():
    return FileResponse(os.path.join(os.path.dirname(os.path.abspath(__file__)), "painel.html"))


@app.on_event("startup")
def iniciar():
    registrar("/sd/coordenadores/" + NOME, {"nome": NOME, "url": URL}, 5)
    threading.Thread(target=eleicao, daemon=True).start()
    threading.Thread(target=atualizar_estados, daemon=True).start()
    threading.Thread(target=publicar_pendentes, daemon=True).start()


# ---------------- Interceptador: passa por TODAS as chamadas ----------------
@app.middleware("http")
async def interceptador(request: Request, proxima):
    inicio = time.perf_counter()
    resposta = await proxima(request)
    ms = (time.perf_counter() - inicio) * 1000
    print("[interceptador] %s origem=%s %s %s -> %d em %.1f ms" % (
        NOME, request.client.host, request.method, request.url.path, resposta.status_code, ms), flush=True)
    resposta.headers["X-Coordenador"] = NOME
    return resposta


class NovaTarefa(BaseModel):
    codigo: Optional[str] = None     # código Python com def run(entrada, estado, checkpoint)
    bc: Optional[str] = None         # OU uma expressão para o programa legado bc
    entrada: dict = {}


def so_lider():
    if not eu_sou_lider:
        raise HTTPException(503, {"erro": "não sou o líder", "lider": etcd_get("/sd/lider")})


@app.post("/tarefas", status_code=202)
def submeter(t: NovaTarefa):
    so_lider()
    while True:
        tid = uuid.uuid4().hex
        registro = {"id": tid, "estado": "recebida", "criada": time.time(),
                    "tipo": "bc" if t.bc else "código", "historico": []}
        tarefa = {"id": tid, "codigo": t.codigo, "bc": t.bc, "entrada": t.entrada}
        if etcd_cria_tarefa(tid, registro, tarefa):
            break
    return {"id": tid}


@app.get("/tarefas")
def listar():
    return list(etcd_lista("/sd/tarefas/").values())


@app.get("/tarefas/{tid}")
def consultar(tid: str):
    t = etcd_get("/sd/tarefas/" + tid)
    if not t:
        raise HTTPException(404, "tarefa não existe")
    t["checkpoint"] = etcd_get("/sd/checkpoints/" + tid)
    return t


@app.post("/tarefas/{tid}/migrar")
def migrar(tid: str):
    so_lider()
    etcd_put("/sd/migrar/" + tid, True)
    return {"ok": "a tarefa migra no próximo checkpoint"}


@app.get("/cluster")
def cluster():
    return {"eu": NOME, "lider": etcd_get("/sd/lider"),
            "coordenadores": etcd_lista("/sd/coordenadores/"), "workers": etcd_lista("/sd/workers/")}
