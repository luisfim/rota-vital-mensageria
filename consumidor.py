"""Retira pedidos, gera guias e confirma somente após o processamento."""
import argparse
import json
import os
import time
from datetime import datetime
from sqs_config import cliente, url_fila


def processar(pedido):
    if not isinstance(pedido, dict) or not pedido.get('requisicaoId'):
        raise ValueError('mensagem sem requisicaoId')
    # Simula o tempo de emissão e facilita a concorrência entre processos.
    time.sleep(0.20)
    return 'G-' + pedido['requisicaoId']


def tratar(sqs, url, mensagem, emitir, nome):
    dados = {'consumidor': nome, 'pid': os.getpid(),
             'message_id': mensagem['MessageId'],
             'tentativa': int(mensagem['Attributes']['ApproximateReceiveCount'])}
    try:
        pedido = json.loads(mensagem['Body'])
        guia = processar(pedido)
        emitir('GERADA', **dados, guia=guia, hospital=pedido.get('hospital'))
        sqs.delete_message(QueueUrl=url, ReceiptHandle=mensagem['ReceiptHandle'])
        emitir('ACK', **dados, guia=guia, requisicao=pedido['requisicaoId'])
    except Exception as erro:
        # Não chama DeleteMessage quando o processamento falha.
        emitir('FALHA', **dados, erro=str(erro))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('nome', nargs='?', default='C1')
    parser.add_argument('--json', action='store_true', help='Saída estruturada para a demonstração')
    args = parser.parse_args()

    def emitir(tipo, **dados):
        evento = dict(tipo=tipo, timestamp=time.time(), **dados)
        if args.json:
            print(json.dumps(evento, ensure_ascii=True), flush=True)
        else:
            hora = datetime.fromtimestamp(evento['timestamp']).strftime('%H:%M:%S')
            print(hora, tipo, ' '.join(f'{k}={v}' for k, v in dados.items()), flush=True)

    sqs = cliente()
    url = url_fila(sqs)
    emitir('PRONTO', consumidor=args.nome, pid=os.getpid())
    try:
        while True:
            resposta = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=1,
                                           WaitTimeSeconds=10,
                                           MessageSystemAttributeNames=['ApproximateReceiveCount'])
            for mensagem in resposta.get('Messages', []):
                tratar(sqs, url, mensagem, emitir, args.nome)
    except KeyboardInterrupt:
        pass


if __name__ == '__main__':
    main()
