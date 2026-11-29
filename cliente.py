"""Cliente do MiniGrid.

    python cliente.py enviar primos.py '{"n": 100000}'   submete e espera a notificação
    python cliente.py bc "4*a(1)"                          usa o programa legado bc
    python cliente.py estado <id>
    python cliente.py lista
    python cliente.py cluster
    python cliente.py migrar <id>
    python cliente.py painel                               acompanha todos os eventos

O cliente só conhece o etcd (para achar o coordenador líder) e o RabbitMQ
(para ser notificado). Ele nunca sabe onde nem em quantos workers a tarefa roda.
"""
import json
import sys
import time

import requests

from comum import EXCHANGE_EVENTOS, FINAIS, conectar_rabbit, etcd_get


def chamar(metodo, caminho, **kw):
    """Chamada remota ao coordenador líder; se ele cair, acha o novo líder e repete."""
    for _ in range(20):
        try:
            lider = etcd_get("/sd/lider")
            if lider:
                inicio = time.time()
                r = requests.request(metodo, lider["url"] + caminho, timeout=10, **kw)
                if r.status_code != 503:
                    print("  (atendido por %s em %.0f ms)" % (r.headers.get("X-Coordenador"),
                                                              (time.time() - inicio) * 1000))
                    return r.json()
        except requests.RequestException:
            pass
        print("  coordenador indisponível, procurando o líder de novo...")
        time.sleep(1)
    sys.exit("nenhum coordenador respondeu")


def assinar(chave):
    """Fila temporária ligada ao exchange de eventos (publicação/assinatura)."""
    con, ch = conectar_rabbit()
    fila = ch.queue_declare("", exclusive=True).method.queue
    ch.queue_bind(fila, EXCHANGE_EVENTOS, chave)
    return con, ch, fila


def mostrar(ev):
    extra = {k: v for k, v in ev.items() if k not in ("id", "estado", "hora")}
    print(time.strftime("%H:%M:%S"), ev["id"], ev["estado"].ljust(11), json.dumps(extra, ensure_ascii=False))


def enviar(corpo):
    con, ch, fila = assinar("#")                 # assina antes, para não perder eventos
    tid = chamar("POST", "/tarefas", json=corpo)["id"]
    print("tarefa enviada, id =", tid, "(o cliente não espera: será notificado)")
    for metodo, _, msg in ch.consume(fila, auto_ack=True):
        ev = json.loads(msg)
        if ev["id"] == tid:
            mostrar(ev)
            if ev["estado"] in FINAIS:
                break
    con.close()


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "ajuda"
    if cmd == "enviar":
        entrada = json.loads(sys.argv[3]) if len(sys.argv) > 3 else {}
        enviar({"codigo": open(sys.argv[2], encoding="utf-8").read(), "entrada": entrada})
    elif cmd == "bc":
        enviar({"bc": sys.argv[2]})
    elif cmd == "estado":
        print(json.dumps(chamar("GET", "/tarefas/" + sys.argv[2]), indent=2, ensure_ascii=False))
    elif cmd == "lista":
        for t in chamar("GET", "/tarefas"):
            print(t["id"], t["estado"].ljust(11), t.get("worker", "-"))
    elif cmd == "cluster":
        print(json.dumps(chamar("GET", "/cluster"), indent=2, ensure_ascii=False))
    elif cmd == "migrar":
        print(chamar("POST", "/tarefas/%s/migrar" % sys.argv[2]))
    elif cmd == "painel":
        print("painel de monitoramento: todos os eventos (Ctrl+C para sair)")
        con, ch, fila = assinar("#")
        for _, _, msg in ch.consume(fila, auto_ack=True):
            mostrar(json.loads(msg))
    else:
        print(__doc__)


if __name__ == "__main__":
    main()
