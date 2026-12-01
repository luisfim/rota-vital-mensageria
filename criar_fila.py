from sqs_config import cliente, criar_fila

if __name__ == '__main__':
    sqs = cliente()
    url = criar_fila(sqs)
    atributos = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=['VisibilityTimeout'])['Attributes']
    print('QueueUrl:', url)
    print('VisibilityTimeout:', atributos['VisibilityTimeout'], 'segundos')
