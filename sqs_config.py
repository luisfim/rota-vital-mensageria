"""Configuração local, sem conta AWS e sem credenciais reais."""
import boto3
from botocore.config import Config

ENDPOINT = 'http://localhost:9324'
FILA = 'guias'
VISIBILITY_TIMEOUT = 15


def cliente():
    return boto3.client('sqs', endpoint_url=ENDPOINT, region_name='us-east-1',
                        aws_access_key_id='x', aws_secret_access_key='x',
                        config=Config(connect_timeout=2, read_timeout=15,
                                      retries={'max_attempts': 0}))


def url_fila(sqs):
    return sqs.get_queue_url(QueueName=FILA)['QueueUrl']


def criar_fila(sqs):
    return sqs.create_queue(QueueName=FILA, Attributes={
        'VisibilityTimeout': str(VISIBILITY_TIMEOUT)})['QueueUrl']
