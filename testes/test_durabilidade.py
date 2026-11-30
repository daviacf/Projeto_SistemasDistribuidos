import base64
import json
import socket
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pika
import requests

import comum
import coordenador
import worker
from testes.fixtures import (CHECKPOINT, CODIGO, ENTRADA, ENTREGA_NORMAL, ENTREGA_REENTREGUE,
                             REGISTRO, REGISTRO_CONCLUIDO, RESPOSTA_TRANSACAO, TAREFA, TAREFA_ID)


class DurabilidadeTest(unittest.TestCase):
    def test_registra_tarefa_e_publicacao_na_mesma_transacao(self):
        # Given
        resposta = RESPOSTA_TRANSACAO

        # When
        with patch.object(comum, "_etcd", return_value=resposta) as etcd:
            criada = comum.etcd_cria_tarefa(TAREFA_ID, REGISTRO, TAREFA)

        # Then
        self.assertTrue(criada)
        caminho, transacao = etcd.call_args.args
        self.assertEqual(caminho, "kv/txn")
        escritas = {
            base64.b64decode(item["request_put"]["key"]).decode():
            json.loads(base64.b64decode(item["request_put"]["value"]))
            for item in transacao["success"]
        }
        self.assertEqual(escritas["/sd/tarefas/" + TAREFA_ID], REGISTRO)
        self.assertEqual(escritas["/sd/publicacoes/" + TAREFA_ID], TAREFA)
        self.assertEqual(base64.b64decode(transacao["compare"][0]["key"]).decode(),
                         "/sd/tarefas/" + TAREFA_ID)

    def test_submissao_persiste_antes_de_retornar_sem_depender_do_rabbit(self):
        # Given
        nova = coordenador.NovaTarefa(codigo=CODIGO, entrada=ENTRADA)

        # When
        with patch.object(coordenador, "eu_sou_lider", True), \
             patch.object(coordenador.uuid, "uuid4", return_value=SimpleNamespace(hex=TAREFA_ID)), \
             patch.object(coordenador.time, "time", return_value=REGISTRO["criada"]), \
             patch.object(coordenador, "etcd_cria_tarefa", return_value=True) as criar, \
             patch.object(coordenador, "conectar_rabbit") as rabbit:
            resposta = coordenador.submeter(nova)

        # Then
        self.assertEqual(resposta, {"id": TAREFA_ID})
        criar.assert_called_once_with(TAREFA_ID, REGISTRO, TAREFA)
        rabbit.assert_not_called()

    def test_remove_publicacao_somente_apos_confirmacao(self):
        # Given
        conexao = MagicMock(is_open=True)
        canal = MagicMock()

        # When
        with patch.object(coordenador, "eu_sou_lider", True), \
             patch.object(coordenador, "etcd_lista", return_value={TAREFA_ID: TAREFA}), \
             patch.object(coordenador, "conectar_rabbit", return_value=(conexao, canal)), \
             patch.object(coordenador, "publicar_evento"), \
             patch.object(coordenador, "publicar_tarefa") as publicar, \
             patch.object(coordenador, "etcd_apaga") as apagar:
            coordenador.despachar_pendentes()

        # Then
        publicar.assert_called_once_with(canal, TAREFA)
        apagar.assert_called_once_with("/sd/publicacoes/" + TAREFA_ID)
        conexao.close.assert_called_once()

    def test_mantem_publicacao_se_confirmacao_falhar(self):
        # Given
        conexao = MagicMock(is_open=True)
        canal = MagicMock()
        falha = pika.exceptions.AMQPConnectionError("conexão interrompida")

        # When
        with patch.object(coordenador, "eu_sou_lider", True), \
             patch.object(coordenador, "etcd_lista", return_value={TAREFA_ID: TAREFA}), \
             patch.object(coordenador, "conectar_rabbit", return_value=(conexao, canal)), \
             patch.object(coordenador, "publicar_evento"), \
             patch.object(coordenador, "publicar_tarefa", side_effect=falha), \
             patch.object(coordenador, "etcd_apaga") as apagar:
            with self.assertRaises(pika.exceptions.AMQPConnectionError):
                coordenador.despachar_pendentes()

        # Then
        apagar.assert_not_called()
        conexao.close.assert_called_once()

    def test_ativa_confirmacao_e_exige_roteamento_da_tarefa(self):
        # Given
        conexao = MagicMock()
        canal = conexao.channel.return_value

        # When
        with patch.object(comum.pika, "BlockingConnection", return_value=conexao):
            _, canal_conectado = comum.conectar_rabbit()
            comum.publicar_tarefa(canal_conectado, TAREFA)

        # Then
        canal.confirm_delivery.assert_called_once()
        self.assertTrue(canal.basic_publish.call_args.kwargs["mandatory"])
        self.assertEqual(canal.basic_publish.call_args.args[3].delivery_mode, 2)

    def test_tenta_conectar_novamente_quando_dns_esta_indisponivel(self):
        # Given
        conexao = MagicMock()
        falha = socket.gaierror("nome indisponível")

        # When
        with patch.object(comum.pika, "BlockingConnection", side_effect=[falha, conexao]) as conectar, \
             patch.object(comum.time, "sleep"):
            resultado, _ = comum.conectar_rabbit()

        # Then
        self.assertIs(resultado, conexao)
        self.assertEqual(conectar.call_count, 2)

    def test_falha_no_checkpoint_nao_confirma_nem_marca_tarefa_como_falha(self):
        # Given
        canal = MagicMock()
        entrega = SimpleNamespace(**ENTREGA_NORMAL)
        falha = requests.ConnectionError("etcd indisponível")

        # When
        with patch.object(worker, "etcd_get", return_value=None), \
             patch.object(worker, "publicar_evento") as evento, \
             patch.object(worker, "executar_codigo", side_effect=falha), \
             patch.object(worker, "etcd_apaga") as apagar:
            with self.assertRaises(requests.ConnectionError):
                worker.ao_receber(canal, entrega, None, json.dumps(TAREFA))

        # Then
        canal.basic_ack.assert_not_called()
        apagar.assert_not_called()
        self.assertEqual([call.args[2] for call in evento.call_args_list], ["em_execucao"])

    def test_falha_ao_republicar_nao_confirma_entrega_original(self):
        # Given
        canal = MagicMock()
        entrega = SimpleNamespace(**ENTREGA_NORMAL)
        falha = pika.exceptions.AMQPConnectionError("publicação não confirmada")

        # When
        with patch.object(worker, "etcd_get", return_value=None), \
             patch.object(worker, "publicar_evento"), \
             patch.object(worker, "executar_codigo", return_value=("migrar", "sobrecarga")), \
             patch.object(worker, "publicar_tarefa", side_effect=falha):
            with self.assertRaises(pika.exceptions.AMQPConnectionError):
                worker.ao_receber(canal, entrega, None, json.dumps(TAREFA))

        # Then
        canal.basic_ack.assert_not_called()

    def test_reentrega_ja_concluida_nao_executa_novamente(self):
        # Given
        canal = MagicMock()
        entrega = SimpleNamespace(**ENTREGA_REENTREGUE)

        # When
        with patch.object(worker, "etcd_get", return_value=REGISTRO_CONCLUIDO), \
             patch.object(worker, "executar_codigo") as executar:
            worker.ao_receber(canal, entrega, None, json.dumps(TAREFA))

        # Then
        executar.assert_not_called()
        canal.basic_ack.assert_called_once_with(entrega.delivery_tag)

    def test_falha_ao_salvar_checkpoint_encerra_sandbox(self):
        # Given
        processo = MagicMock()
        processo.stdout = ["CHECKPOINT " + json.dumps(CHECKPOINT)]
        processo.poll.return_value = None
        falha = requests.ConnectionError("etcd indisponível")

        # When
        with patch.object(worker.subprocess, "Popen", return_value=processo), \
             patch.object(worker.tempfile, "mkdtemp"), \
             patch.object(worker, "etcd_put", side_effect=falha):
            with self.assertRaises(requests.ConnectionError):
                worker.executar_codigo(TAREFA, None)

        # Then
        processo.kill.assert_called_once()
        processo.wait.assert_called_once()


if __name__ == "__main__":
    unittest.main()
