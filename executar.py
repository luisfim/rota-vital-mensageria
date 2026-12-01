"""Executa os dois experimentos reais e registra as evidências observadas."""
import os
import sys
import subprocess
import time
import json
import queue
import threading
import shutil
from pathlib import Path
from datetime import datetime
from collections import Counter

ROOT = Path(__file__).resolve().parent
os.chdir(ROOT)
PASTA = ROOT / 'evidencias'
NOME = 'rota-vital-mensageria'
IMAGEM = 'softwaremill/elasticmq-native'


def bootstrap():
    try:
        import boto3
        return
    except ImportError:
        pass
    ambiente = ROOT / '.venv'
    python = ambiente / ('Scripts/python.exe' if os.name == 'nt' else 'bin/python')
    if not python.exists():
        subprocess.run([sys.executable, '-m', 'venv', str(ambiente)], check=True)
    if subprocess.run([str(python), '-c', 'import boto3'], capture_output=True).returncode:
        subprocess.run([str(python), '-m', 'pip', 'install', '-r', 'requirements.txt'], check=True)
    sys.exit(subprocess.call([str(python), str(ROOT / 'executar.py'), *sys.argv[1:]]))


def comando(args, log, check=True):
    log('$ ' + ' '.join(map(str, args)))
    r = subprocess.run(args, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                       encoding='utf-8', errors='replace')
    if r.stdout.strip():
        log(r.stdout.strip())
    if check and r.returncode:
        raise RuntimeError(f'Comando falhou (codigo {r.returncode}): {args[0]}')
    return r


def iniciar_fila(log):
    from sqs_config import cliente, criar_fila
    # Remove somente o container dedicado a esta demonstração, se existir.
    anterior = subprocess.run(['docker', 'container', 'inspect', NOME], capture_output=True)
    if anterior.returncode == 0:
        comando(['docker', 'rm', '-f', NOME], log)
    comando(['docker', 'run', '-d', '--name', NOME, '-p', '127.0.0.1:9324:9324', IMAGEM], log)
    comando(['docker', 'ps', '--filter', f'name={NOME}'], log)
    sqs = cliente()
    limite = time.monotonic() + 45
    while True:
        try:
            sqs.list_queues()
            break
        except Exception:
            if time.monotonic() >= limite:
                raise RuntimeError('ElasticMQ nao respondeu na porta 9324.')
            time.sleep(.5)
    url = criar_fila(sqs)
    atributos = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=['VisibilityTimeout'])['Attributes']
    log(f'Fila Standard: guias | QueueUrl: {url}')
    log(f'VisibilityTimeout confirmado pela API: {atributos["VisibilityTimeout"]} segundos')
    if atributos['VisibilityTimeout'] != '15':
        raise RuntimeError('VisibilityTimeout diferente de 15 segundos.')
    return sqs, url


def ler_processo(proc, caixa):
    for linha in proc.stdout:
        try:
            caixa.put(json.loads(linha))
        except ValueError:
            caixa.put({'tipo': 'SAIDA', 'texto': linha.rstrip()})


def formatar(e):
    if e['tipo'] == 'SAIDA':
        return e['texto']
    hora = datetime.fromtimestamp(e['timestamp']).strftime('%H:%M:%S.%f')[:-3]
    prefixo = f'{hora} [{e["consumidor"]} PID={e["pid"]}]'
    if e['tipo'] == 'PRONTO':
        return prefixo + ' consumidor pronto'
    if e['tipo'] == 'FALHA':
        return (f'{prefixo} FALHA: {e["erro"]}; sem ACK | '
                f'ApproximateReceiveCount={e["tentativa"]} | MessageId={e["message_id"]}')
    if e['tipo'] == 'GERADA':
        return f'{prefixo} GERADA {e["guia"]} ({e["hospital"]})'
    return f'{prefixo} ACK / DeleteMessage: {e["guia"]}'


def resumir(eventos, invalida):
    acks = sorted((e for e in eventos if e['tipo'] == 'ACK'), key=lambda e: e['timestamp'])
    falhas = sorted((e for e in eventos if e['tipo'] == 'FALHA' and e['message_id'] == invalida),
                    key=lambda e: e['timestamp'])
    ids = [e['requisicao'] for e in acks]
    esperado = [f'R-{i:03d}' for i in range(1, 21)]
    return {'acks': len(acks), 'unicas': len(set(ids)), 'completo': set(ids) == set(esperado),
            'divisao': dict(Counter(e['consumidor'] for e in acks)),
            'pids': {e['consumidor']: e['pid'] for e in eventos if e['tipo'] == 'PRONTO'},
            'ordem': ids, 'ordem_mantida': ids == esperado,
            'tentativas': [e['tentativa'] for e in falhas],
            'intervalo': round(falhas[1]['timestamp'] - falhas[0]['timestamp'], 2) if len(falhas) >= 2 else None,
            'invalida': invalida}


def linhas_resumo(r):
    divisao = ', '.join(f'{k} (PID {r["pids"].get(k)}): {v}' for k,v in sorted(r['divisao'].items()))
    return [f'Guias unicas confirmadas: {r["unicas"]}/20 | ACKs: {r["acks"]}',
            f'Divisao das mensagens confirmadas: {divisao}',
            'Ordem de confirmacao: ' + ('mantida' if r['ordem_mantida'] else 'nao mantida'),
            'Sequencia: ' + ', '.join(r['ordem']),
            f'Mensagem invalida: {r["invalida"]}',
            f'ApproximateReceiveCount: {r["tentativas"]} | intervalo: {r["intervalo"]} s']


def experimento(n):
    arquivo = PASTA / f'0{n}_experimento_{n}_consumidor{"es" if n == 2 else ""}.txt'
    with arquivo.open('w', encoding='utf-8') as f:
        def log(s):
            print(s, flush=True)
            f.write(s + '\n'); f.flush()
        log('\n' + '='*68)
        log(f'EXPERIMENTO {n}: {n} CONSUMIDOR(ES) | {datetime.now().isoformat(timespec="seconds")}')
        log('='*68)
        sqs, url = iniciar_fila(log)
        caixa = queue.Queue()
        eventos = []
        processos = []
        try:
            for i in range(1, n+1):
                args = [sys.executable, '-u', 'consumidor.py', f'C{i}', '--json']
                log(f'$ python consumidor.py C{i} --json (processo independente)')
                proc = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                        text=True, encoding='utf-8', errors='replace')
                processos.append(proc)
                threading.Thread(target=ler_processo, args=(proc, caixa), daemon=True).start()
            def receber():
                try:
                    evento = caixa.get(timeout=.5)
                except queue.Empty:
                    if any(p.poll() is not None for p in processos):
                        raise RuntimeError('Um consumidor encerrou antes da hora. Veja a saida acima.')
                    return None
                eventos.append(evento); log(formatar(evento)); return evento
            limite = time.monotonic() + 20
            while sum(e['tipo'] == 'PRONTO' for e in eventos) < n:
                if time.monotonic() >= limite:
                    raise RuntimeError('Consumidores nao ficaram prontos.')
                receber()
            # Os consumidores já estão concorrendo quando o produtor publica.
            saida = comando([sys.executable, 'produtor.py'], log).stdout
            invalida = next(linha.split(': ', 1)[1].strip() for linha in saida.splitlines()
                            if linha.startswith('MessageId da invalida: '))
            limite = time.monotonic() + 65
            while time.monotonic() < limite:
                receber()
                r = resumir(eventos, invalida)
                if r['completo'] and len(r['tentativas']) >= 2:
                    break
            r = resumir(eventos, invalida)
            log('\nRESUMO REAL:')
            for linha in linhas_resumo(r): log(linha)
            if not r['completo'] or len(r['tentativas']) < 2 or r['tentativas'][1] <= r['tentativas'][0] or (n == 2 and len(r['divisao']) != 2):
                raise RuntimeError('Demonstracao incompleta. Confira os logs e execute novamente.')
            if r['intervalo'] < 14:
                raise RuntimeError('Reentrega observada antes do intervalo esperado; confira os logs.')
            return r
        finally:
            for p in processos:
                if p.poll() is None: p.terminate()
            for p in processos:
                try: p.wait(timeout=5)
                except subprocess.TimeoutExpired: p.kill(); p.wait()


def atualizar_readme(a, b):
    linhas = ['<!-- RESULTADOS_INICIO -->', '### Resultados observados na execução local', '',
              'Registro gerado em ' + datetime.now().strftime('%d/%m/%Y às %H:%M:%S') + '.', '']
    for n,r in [(1,a),(2,b)]:
        linhas += [f'**Experimento {n}: {n} consumidor(es)**', '']
        linhas += ['- ' + s for s in linhas_resumo(r)]
        linhas += ['']
    linhas += ['Validação prática: os dois experimentos confirmaram as 20 requisições distintas; no segundo, ambos os processos confirmaram mensagens. A mesma mensagem inválida reapareceu com contador crescente. Os registros completos estão em `evidencias/`.', '', '<!-- RESULTADOS_FIM -->']
    readme = ROOT / 'README.md'
    s = readme.read_text(encoding='utf-8')
    inicio = s.index('<!-- RESULTADOS_INICIO -->'); fim = s.index('<!-- RESULTADOS_FIM -->') + len('<!-- RESULTADOS_FIM -->')
    readme.write_text(s[:inicio] + '\n'.join(linhas) + s[fim:], encoding='utf-8')


def main():
    if not shutil.which('docker'):
        raise RuntimeError('Docker nao encontrado. Instale e abra o Docker Desktop ou inicie o Docker no Linux.')
    if subprocess.run(['docker', 'info'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode:
        raise RuntimeError('Docker nao esta rodando ou seu usuario nao tem permissao. Abra o Docker Desktop ou inicie o servico Docker.')
    if '--preparar' in sys.argv:
        subprocess.run(['docker', 'pull', IMAGEM], check=True)
        subprocess.run([sys.executable, '-m', 'unittest', '-v'], check=True)
        print('Ambiente pronto. Execute novamente sem --preparar para a demonstracao.')
        return
    PASTA.mkdir(exist_ok=True)
    a = experimento(1)
    b = experimento(2)
    atualizar_readme(a,b)
    with (PASTA / '03_resumo.txt').open('w', encoding='utf-8') as f:
        def log(s): print(s, flush=True); f.write(s+'\n'); f.flush()
        log('\n'+'='*68+'\nDEMONSTRACAO CONCLUIDA - RESULTADOS REAIS\n'+'='*68)
        comando(['docker','ps','--filter',f'name={NOME}'],log)
        log('Fila guias (Standard) | VisibilityTimeout: 15 segundos')
        for n,r in [(1,a),(2,b)]:
            log(f'\nEXPERIMENTO {n}:')
            for s in linhas_resumo(r): log(s)
        log('\nREADME atualizado automaticamente; registros salvos em evidencias/.')
        log('Tire um print desta tela e dos logs dos experimentos. O container segue ativo.')
        log(f'Para encerrar depois: docker rm -f {NOME}')


if __name__ == '__main__':
    try:
        bootstrap()
        main()
    except (RuntimeError, subprocess.CalledProcessError, OSError) as e:
        print(f'\nERRO: {e}', file=sys.stderr)
        sys.exit(1)
