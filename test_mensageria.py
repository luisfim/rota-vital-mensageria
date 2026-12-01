import json
import unittest
from unittest.mock import patch
from botocore.stub import Stubber
from sqs_config import cliente, criar_fila
from consumidor import tratar
from produtor import publicar
from executar import resumir

URL = 'http://localhost:9324/000000000000/guias'

class MensageriaTest(unittest.TestCase):
    def test_criacao_da_fila(self):
        sqs = cliente()
        with Stubber(sqs) as stub:
            stub.add_response('create_queue', {'QueueUrl': URL},
                              {'QueueName': 'guias', 'Attributes': {'VisibilityTimeout': '15'}})
            self.assertEqual(criar_fila(sqs), URL)
            stub.assert_no_pending_responses()

    def test_produtor_20_validas_e_uma_invalida(self):
        sqs = cliente()
        with Stubber(sqs) as stub:
            for i in range(1, 21):
                pedido = {'requisicaoId': f'R-{i:03d}', 'hospital': 'H-Recife'}
                stub.add_response('send_message', {'MessageId': str(i)},
                                  {'QueueUrl': URL, 'MessageBody': json.dumps(pedido)})
            stub.add_response('send_message', {'MessageId': 'invalida'},
                              {'QueueUrl': URL, 'MessageBody': json.dumps({'hospital': 'H-Recife'})})
            self.assertEqual(publicar(sqs, URL), 'invalida')
            stub.assert_no_pending_responses()

    def test_confirma_depois_de_processar(self):
        sqs = cliente(); eventos = []
        m = {'MessageId':'valida', 'ReceiptHandle':'r', 'Attributes':{'ApproximateReceiveCount':'1'},
             'Body':json.dumps({'requisicaoId':'R-001','hospital':'H-Recife'})}
        with Stubber(sqs) as stub, patch('consumidor.time.sleep'):
            stub.add_response('delete_message', {}, {'QueueUrl':URL,'ReceiptHandle':'r'})
            tratar(sqs, URL, m, lambda tipo, **kw: eventos.append(tipo), 'C1')
            stub.assert_no_pending_responses()
        self.assertEqual(eventos, ['GERADA','ACK'])

    def test_invalida_nao_confirma(self):
        sqs = cliente(); eventos = []
        m = {'MessageId':'invalida', 'ReceiptHandle':'r', 'Attributes':{'ApproximateReceiveCount':'2'},
             'Body':json.dumps({'hospital':'H-Recife'})}
        # Sem resposta de DeleteMessage: nenhuma chamada é permitida.
        with Stubber(sqs):
            tratar(sqs, URL, m, lambda tipo, **kw: eventos.append((tipo,kw)), 'C2')
        self.assertEqual([e[0] for e in eventos], ['FALHA'])
        self.assertEqual(eventos[0][1]['tentativa'], 2)
        self.assertEqual(eventos[0][1]['erro'], 'mensagem sem requisicaoId')

    def test_resumo(self):
        eventos = [dict(tipo='PRONTO', consumidor='C1',pid=100),dict(tipo='PRONTO',consumidor='C2',pid=101)]
        eventos += [dict(tipo='ACK', requisicao=f'R-{i:03d}', consumidor='C1' if i%2 else 'C2',timestamp=i) for i in range(1,21)]
        eventos += [dict(tipo='FALHA', message_id='x',tentativa=1,timestamp=20),dict(tipo='FALHA',message_id='x',tentativa=2,timestamp=35)]
        r = resumir(eventos,'x')
        self.assertTrue(r['completo']); self.assertEqual(r['divisao'],{'C1':10,'C2':10})
        self.assertEqual(r['intervalo'],15); self.assertTrue(r['ordem_mantida'])

if __name__ == '__main__':
    unittest.main()
