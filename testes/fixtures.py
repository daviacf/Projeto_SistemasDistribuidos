TAREFA_ID = "0123456789abcdef0123456789abcdef"
CODIGO = "def run(entrada, estado, checkpoint):\n    return entrada['valor']\n"
ENTRADA = {"valor": 42}
TAREFA = {"id": TAREFA_ID, "codigo": CODIGO, "bc": None, "entrada": ENTRADA}
REGISTRO = {
    "id": TAREFA_ID,
    "estado": "recebida",
    "criada": 123.0,
    "tipo": "código",
    "historico": [],
}
REGISTRO_CONCLUIDO = {**REGISTRO, "estado": "concluida"}
CHECKPOINT = {"proximo": 10}
ENTREGA_NORMAL = {"redelivered": False, "delivery_tag": 1}
ENTREGA_REENTREGUE = {"redelivered": True, "delivery_tag": 1}
RESPOSTA_TRANSACAO = {"succeeded": True}
