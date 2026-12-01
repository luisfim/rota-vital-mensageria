"""Publica 20 requisições válidas e uma inválida."""
import json
from sqs_config import cliente, url_fila


def publicar(sqs, url):
    for i in range(1, 21):
        pedido = {'requisicaoId': f'R-{i:03d}', 'hospital': 'H-Recife'}
        sqs.send_message(QueueUrl=url, MessageBody=json.dumps(pedido))
    resposta = sqs.send_message(QueueUrl=url, MessageBody=json.dumps({'hospital': 'H-Recife'}))
    return resposta['MessageId']


if __name__ == '__main__':
    sqs = cliente()
    invalida = publicar(sqs, url_fila(sqs))
    print('21 mensagens enviadas: 20 validas e 1 invalida.')
    print(f'MessageId da invalida: {invalida}')
