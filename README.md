# Rota Vital — Mensageria com ElasticMQ

Atividade individual 2 · Infraestrutura de Software · ADS · CESAR School · 2026.2

**Estudante:** Luis Lucena  
**Caminho escolhido:** A — ElasticMQ local, com Docker e Python/boto3. Não é necessário ter conta AWS, cartão de crédito ou credenciais reais.

## Objetivo

Demonstrar a emissão assíncrona de guias de transporte do Rota Vital: um produtor publica requisições na fila Standard `guias`, e um ou dois consumidores independentes recebem os pedidos, simulam a emissão da guia e confirmam o processamento. Uma requisição inválida, sem `requisicaoId`, provoca uma falha proposital e permite observar a reentrega após o visibility timeout de 15 segundos.

```mermaid
flowchart LR
    P[Produtor] -->|20 pedidos válidos e 1 inválido| F[(Fila guias)]
    F --> C1[Consumidor C1]
    F --> C2[Consumidor C2]
    C1 -->|DeleteMessage após sucesso| F
    C2 -->|DeleteMessage após sucesso| F
    F -->|Reentrega após 15 s se não houver ACK| F
```

## Como rodar

Pré-requisitos: Docker em execução e Python 3.12 (ou versão compatível). O boto3 é instalado automaticamente em um ambiente virtual se não estiver disponível. A fila é criada pelo SDK boto3, equivalente ao comando `aws sqs create-queue`, sem depender da instalação da AWS CLI.

Na pasta do projeto, execute:

```bash
python executar.py --preparar
python executar.py
```

No Linux, use `python3` caso `python` não exista. No Windows, pode usar `py` caso `python` não funcione. O primeiro comando baixa a imagem Docker e prepara as dependências, se necessário. O segundo realiza os dois experimentos usando processos Python separados, identificados por nome e PID. O demonstrador cria um container dedicado novo para cada experimento, evitando que a mensagem inválida da primeira execução interfira na segunda. Não usa dados de produção.

O script verifica a configuração real da fila, aguarda 20 requisições distintas confirmadas e duas entregas da mesma mensagem inválida em cada etapa, e verifica a participação dos dois consumidores na segunda. O resultado é escrito no README e em `evidencias/`. A imagem e os tempos de inicialização dependem do computador. Se a porta 9324 estiver ocupada, libere-a antes de iniciar. O script remove apenas o container dedicado chamado `rota-vital-mensageria` de uma execução anterior.

Para encerrar o ElasticMQ após a demonstração:

```bash
docker rm -f rota-vital-mensageria
```

### Execução manual (alternativa)

Em um terminal, na pasta do projeto:

```bash
python -m pip install -r requirements.txt
docker run --rm -p 9324:9324 softwaremill/elasticmq-native
```

Em outro terminal:

```bash
python criar_fila.py
python consumidor.py C1
```

Em um terceiro terminal:

```bash
python produtor.py
```

Observe a reentrega. Para o segundo experimento, interrompa o consumidor e o container com Ctrl+C, inicie um novo container, recrie a fila e execute `python consumidor.py C1` e `python consumidor.py C2` em dois terminais diferentes. Em seguida execute `python produtor.py` em outro terminal. A execução manual não atualiza automaticamente os resultados deste README.

## Experimentos e evidências

1. Um consumidor: gera as 20 guias válidas, confirma cada mensagem usando `DeleteMessage` e não confirma o pedido inválido.
2. Dois consumidores: competem pela mesma fila Standard. A distribuição não precisa ser exatamente igual e a ordem de conclusão pode variar.

<!-- RESULTADOS_INICIO -->
### Resultados observados na execução local

Registro gerado em 01/12/2026 às 16:44:35.

**Experimento 1: 1 consumidor(es)**

- Guias unicas confirmadas: 20/20 | ACKs: 20
- Divisao das mensagens confirmadas: C1 (PID 6880): 20
- Ordem de confirmacao: mantida
- Sequencia: R-001, R-002, R-003, R-004, R-005, R-006, R-007, R-008, R-009, R-010, R-011, R-012, R-013, R-014, R-015, R-016, R-017, R-018, R-019, R-020
- Mensagem invalida: 18be2ecb-1b92-4ffa-96a1-bf41277be527
- ApproximateReceiveCount: [1, 2] | intervalo: 15.03 s

**Experimento 2: 2 consumidor(es)**

- Guias unicas confirmadas: 20/20 | ACKs: 20
- Divisao das mensagens confirmadas: C1 (PID 7187): 10, C2 (PID 7189): 10
- Ordem de confirmacao: mantida
- Sequencia: R-001, R-002, R-003, R-004, R-005, R-006, R-007, R-008, R-009, R-010, R-011, R-012, R-013, R-014, R-015, R-016, R-017, R-018, R-019, R-020
- Mensagem invalida: 26557723-56ce-40a1-af40-d26cfcfc64ed
- ApproximateReceiveCount: [1, 2] | intervalo: 15.02 s

Validação prática: os dois experimentos confirmaram as 20 requisições distintas; no segundo, ambos os processos confirmaram mensagens. A mesma mensagem inválida reapareceu com contador crescente. Os registros completos estão em `evidencias/`.

<!-- RESULTADOS_FIM -->

Os logs registram os comandos, os PIDs, a geração de cada guia, a confirmação (ACK), o MessageId da mensagem inválida, o `ApproximateReceiveCount` e o intervalo entre as falhas. Os prints de tela devem acompanhar os registros na pasta `evidencias/`.

## Respostas às cinco perguntas

### 1. Por que apagar só depois de processar?

Apagar a mensagem funciona como uma confirmação de que o trabalho terminou. Se eu apagasse antes de emitir a guia e o programa falhasse durante a emissão, a requisição já não estaria na fila para outra tentativa. Neste código, `processar` é chamado primeiro e, somente se não lançar uma exceção, o consumidor executa `delete_message`. A mensagem inválida não é apagada.

### 2. Como as mensagens se dividiram? A ordem foi mantida?

A divisão e a sequência de confirmação observadas estão na seção de resultados acima, gerada a partir das saídas dos dois processos. Os consumidores competem pela mesma fila; cada um recebe mensagens disponíveis, não uma cópia de todas as mensagens. A fila Standard do SQS tenta manter a ordem de envio, mas não oferece garantia de ordenação. Mesmo que uma execução preserve a sequência, isso não é uma garantia para as próximas. Além disso, com dois consumidores a ordem de conclusão pode ser diferente da ordem de recebimento.

### 3. O que a entrega pelo menos uma vez exige do consumidor? Como torná-lo idempotente?

O consumidor precisa estar preparado para receber o mesmo pedido mais de uma vez. Por exemplo, a guia pode ter sido emitida e o processo pode falhar antes de confirmar a mensagem. Para evitar emitir duas guias, eu usaria `requisicaoId` como chave única no banco de dados e faria a criação da guia em uma operação atômica, com restrição UNIQUE e tratamento de conflito. Se já existisse uma guia para a requisição, retornaria a existente e confirmaria a mensagem sem repetir o efeito. A demonstração atual apenas simula a emissão no terminal; a persistência idempotente é uma proposta para o sistema real.

### 4. Como funciona o visibility timeout? Para que serve uma DLQ?

Quando um consumidor recebe uma mensagem, ela fica temporariamente invisível para novas retiradas. A fila deste projeto tem timeout de 15 segundos. Como a mensagem sem `requisicaoId` causa uma exceção e não é apagada, ela volta a ficar disponível depois desse prazo. O mesmo MessageId aparece nas tentativas sucessivas e o `ApproximateReceiveCount` aumenta, como registrado nos resultados. Uma DLQ (dead-letter queue) recebe mensagens que falham repetidamente após um limite de tentativas, evitando que continuem sendo processadas indefinidamente e permitindo investigar o erro. Não configurei DLQ neste experimento para que a reentrega fique visível.

### 5. Qual a diferença entre emissão síncrona e assíncrona no Rota Vital?

Na chamada síncrona, o hospital solicita a guia e aguarda a resposta da emissão. Se o serviço estiver lento ou indisponível, o hospital sofre diretamente esse impacto. Na comunicação assíncrona, o pedido entra na fila e o hospital pode receber uma confirmação de recebimento sem esperar a guia ficar pronta. Os consumidores processam no próprio ritmo e podem ser ampliados conforme a demanda. Isso reduz o acoplamento e permite absorver picos de requisições, mas a resposta final deixa de ser imediata e é necessário acompanhar o status do pedido, tratar reentregas e falhas e lidar com eventual atraso.

## Arquivos

- `sqs_config.py`: conexão local e criação da fila.
- `criar_fila.py`: criação e consulta dos atributos da fila para execução manual.
- `produtor.py`: publicação das 21 mensagens.
- `consumidor.py`: processamento e confirmação após sucesso.
- `executar.py`: orquestração dos dois experimentos, validação e registro dos resultados.
- `test_mensageria.py`: testes unitários das chamadas SQS com respostas simuladas (não substituem a demonstração real).
- `evidencias/`: logs reais gerados e capturas de tela da execução.

## Uso de IA

Ferramenta: ChatGPT (OpenAI). Finalidade: auxílio na elaboração do código Python, automatização dos experimentos, testes unitários, organização do README, elaboração inicial das respostas e roteiro de apresentação. A IA auxiliou na redação das respostas; elas devem ser revisadas pelo estudante para refletir sua própria compreensão, conforme a orientação da atividade. Validação: testes unitários com chamadas SQS simuladas e execução local dos experimentos pelo estudante. A confirmação da execução prática e os valores efetivamente observados são registrados automaticamente na seção de resultados quando o demonstrador termina com sucesso. As capturas de tela e o vídeo devem ser obtidos da execução real. Não foram usadas credenciais reais.

## Referências

- [ElasticMQ](https://github.com/softwaremill/elasticmq)
- [Amazon SQS — Standard queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/standard-queues.html)
- [Amazon SQS — Visibility timeout](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html)
- [Amazon SQS — Dead-letter queues](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html)
- Enunciado da Atividade individual 2 — Mensageria, CESAR School, 2026.2.
