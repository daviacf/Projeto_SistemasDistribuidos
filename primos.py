"""Tarefa de exemplo: conta os primos até n, salvando um checkpoint a cada bloco.

Se o worker cair, outro continua de estado["proximo"] (não recomeça do zero).
Entrada: {"n": 100000}
"""
import platform
import time


def run(entrada, estado, checkpoint):
    n = entrada.get("n", 100000)
    estado = estado or {"proximo": 2, "total": 0, "maquinas": []}
    if platform.machine() not in estado["maquinas"]:
        estado["maquinas"].append(platform.machine())   # por onde a tarefa passou

    while estado["proximo"] <= n:
        fim = min(estado["proximo"] + 5000, n + 1)
        for k in range(estado["proximo"], fim):
            if k > 1 and all(k % d for d in range(2, int(k ** 0.5) + 1)):
                estado["total"] += 1
        estado["proximo"] = fim
        time.sleep(1)            # deixa a tarefa lenta para dar tempo de mostrar a migração
        checkpoint(estado)

    return {"primos_ate_n": estado["total"], "maquinas": estado["maquinas"]}
