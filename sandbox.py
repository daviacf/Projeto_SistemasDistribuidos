"""Interpretador isolado (máquina virtual de processo) que executa o código recebido.

O worker roda `python -I sandbox.py`, manda {codigo, entrada, estado} pela
entrada padrão e lê as linhas que este processo escreve:
    CHECKPOINT <json>   progresso salvo pela tarefa
    RESULTADO <json>    valor final
    ERRO <json>         exceção
"""
import json
import sys

saida = sys.stdout
sys.stdout = sys.stderr      # print() da tarefa não se mistura com o protocolo


def enviar(tipo, dado):
    saida.write(tipo + " " + json.dumps(dado) + "\n")
    saida.flush()


job = json.load(sys.stdin)
try:
    escopo = {}
    exec(job["codigo"], escopo)
    resultado = escopo["run"](job["entrada"], job["estado"], lambda estado: enviar("CHECKPOINT", estado))
    enviar("RESULTADO", resultado)
except Exception as e:  # noqa: BLE001
    enviar("ERRO", "%s: %s" % (type(e).__name__, e))
