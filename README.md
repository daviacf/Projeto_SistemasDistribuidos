# MiniGrid — Projeto de Sistemas Distribuídos

**Integrantes:** Davi Filho, Grazielly Lauanne, Livia Dutra, Victor Raphael

O MiniGrid é um pequeno sistema de computação em grade: o usuário envia um
código Python (ou uma conta para o programa legado `bc`), o sistema escolhe um
trabalhador livre, executa e devolve o resultado. Se o trabalhador cair no
meio, outro continua a partir do último checkpoint.

Esta é a versão **mais simples possível**: todo o sistema cabe em 6 arquivos
Python e uma página HTML.

| Arquivo | O que faz | Linhas |
|---|---|---|
| `comum.py` | Funções de acesso ao etcd e ao RabbitMQ, usadas por todos | ~110 |
| `coordenador.py` | API REST, eleição de líder, interceptador | ~130 |
| `worker.py` | Registra no etcd, consome a fila, executa, faz checkpoint e migração, wrapper do `bc` | ~120 |
| `sandbox.py` | Interpretador isolado que executa o código recebido | ~30 |
| `cliente.py` | Cliente de linha de comando e painel de monitoramento | ~100 |
| `primos.py` | Tarefa de exemplo (conta primos, com checkpoints) | ~25 |
| `painel.html` | Interface visual: envia tarefas, mostra líder, workers, tarefas e histórico | ~230 |

## Arquitetura

![Diagrama da arquitetura do MiniGrid](diagrama-arquitetura.svg)

O [diagrama em SVG](diagrama-arquitetura.svg) apresenta as camadas, os
componentes e os ambientes de execução.

```mermaid
flowchart LR
    subgraph Aplicação
        C[cliente.py]
    end
    subgraph Middleware MiniGrid
        E[(etcd<br/>nomes + eleição<br/>+ checkpoints)]
        C1[coordenador-api-replica-1<br/>REST]
        C2[coordenador-api-replica-2<br/>REST]
        R[[RabbitMQ<br/>fila 'tarefas'<br/>exchange 'eventos']]
    end
    subgraph SO / ambiente virtual
        W1[executor-linux-amd64-1<br/>contêiner]
        W2[executor-linux-amd64-2<br/>contêiner]
        W3[executor-linux-arm64<br/>contêiner ARM64 emulado]
        W4[worker Windows<br/>VM de processo]
    end
    C -- 1. quem é o líder? --> E
    C -- 2. RPC POST /tarefas --> C1
    C1 -. réplica .- C2
    C1 -- 3. fila persistente --> R
    R -- 4. consome --> W1 & W2 & W3 & W4
    W1 & W2 & W3 & W4 -- 5. eventos de estado --> R
    R -- 6. notificação --> C
    W1 & W2 & W3 & W4 -- registro + checkpoint --> E
    C1 & C2 -- lease / eleição --> E
```

Camadas: **aplicação** (`cliente.py` e o código das tarefas) → **middleware
MiniGrid** (coordenadores, workers, etcd e RabbitMQ) → **transporte** (TCP:
HTTP para REST/etcd e AMQP para o RabbitMQ) → **SO/ambiente virtual**
(contêiner Linux x86, contêiner Linux ARM emulado, Python no Windows).

### Caminho de uma tarefa

1. O cliente lê no etcd a chave `/sd/lider` para descobrir o endereço do coordenador líder.
2. Faz a chamada remota `POST /tarefas` com o código e a entrada.
3. O líder grava a tarefa e sua publicação pendente no etcd, em uma transação, e responde com o id.
4. O líder publica a tarefa na **fila persistente** `tarefas` e remove a publicação pendente somente após a confirmação do RabbitMQ. Um worker livre pega a tarefa, publica `em_execucao` e roda o código no sandbox, salvando checkpoints no etcd.
5. Ao terminar, publica `concluida` (ou `falhou`) no exchange `eventos` e só então confirma (*ack*) a mensagem.
6. O cliente, que assinou o exchange `eventos`, é **notificado**; o líder grava o estado final no etcd.

## Como executar

Pré-requisitos: Docker Desktop e Python 3.8+.

```
docker compose up --build
```

Isso sobe o projeto `minigrid` com os serviços:

| Serviço | Responsabilidade |
|---|---|
| `registro-etcd` | Registro de nós, eleição e checkpoints |
| `mensageria-rabbitmq` | Filas de tarefas e eventos |
| `coordenador-api-replica-1` e `coordenador-api-replica-2` | Réplicas da API |
| `executor-linux-amd64-1` e `executor-linux-amd64-2` | Execução de tarefas em Linux AMD64 |
| `executor-linux-arm64` | Execução de tarefas em Linux ARM64 |

O Compose usa o prefixo `minigrid` nos nomes dos contêineres. O worker fora
do Docker recebe um nome como `executor-windows-amd64-<id>`.
As portas continuam iguais: coordenadores em `localhost:9001` e `localhost:9002`,
etcd em `23790`, RabbitMQ em `56720` e o painel dele em
<http://localhost:15680> (usuário e senha `sd`).

**Ambiente antigo:** a renomeação não migra automaticamente os dados do
projeto `sd-simples`. O etcd antigo não possui volume persistente: antes de
remover ou recriar seu contêiner, faça um snapshot e restaure-o no volume do
novo etcd para preservar estados e checkpoints. O volume do RabbitMQ mantém o
nome físico `sd-simples_rabbitmq-dados` para preservar as filas existentes; o
Compose pode avisar que ele pertence ao projeto anterior. Não inicie os dois
projetos ao mesmo tempo: eles usam as mesmas portas e o mesmo volume do
RabbitMQ. Depois da migração, voltar ao etcd antigo sem reconciliar os dados
descartaria as alterações posteriores, pois ele não acompanha o novo volume.

**Interface visual:** abra <http://localhost:9001> (ou <http://localhost:9002>). Nela dá para
enviar tarefas (primos, `bc` ou código livre), ver qual coordenador é o líder,
os workers registrados no etcd, o estado de cada tarefa, o histórico de eventos
(incluindo migrações) e pedir a migração de uma tarefa com o botão **migrar**.
A página atualiza sozinha a cada segundo e continua funcionando mesmo se o
coordenador que a serviu cair: ela passa a falar com a outra réplica.

Worker fora do Docker (VM de processo), em outro terminal:

```
powershell -ExecutionPolicy Bypass -File worker-windows.ps1
```

Cliente (outro terminal; na primeira vez rode `pip install -r requirements.txt`):

```
python cliente.py enviar primos.py "{\"n\": 100000}"
python cliente.py bc "4*a(1)"
python cliente.py lista
python cliente.py estado <id>
python cliente.py cluster
python cliente.py migrar <id>
python cliente.py painel
```

### Demonstrações (roteiro do vídeo)

| O que mostrar | Como |
|---|---|
| Tudo visualmente | Deixar <http://localhost:9001> aberto durante o vídeo: líder, workers, tarefas e migrações aparecem ao vivo |
| Inicialização e registro no serviço de nomes | `docker compose up` e depois `python cliente.py cluster` (lista o líder e os workers registrados) |
| Worker que entra depois | Rodar `worker-windows.ps1` e repetir `cluster`: o worker novo aparece e passa a receber tarefas |
| Submissão por RPC e passagem pela fila | Em um terminal, `python cliente.py painel`; em outro, `python cliente.py enviar primos.py`. Mostrar a fila em <http://localhost:15680> |
| Execução em ambientes diferentes, incluindo ARM | Enviar várias tarefas; o campo `arquitetura` mostra `x86_64`, `aarch64` e `amd64` (Windows). Para forçar o ARM: `docker compose stop executor-linux-amd64-1 executor-linux-amd64-2` |
| Migração após desligar o worker | Enviar `primos.py` com `{"n": 300000}`, ver no painel qual worker pegou e rodar `docker compose stop <esse worker>`. Aparece `migrada` e a tarefa termina em outro worker; o resultado lista as máquinas por onde passou |
| Eleição de novo coordenador | Identificar o líder no painel, parar seu serviço com `docker compose stop <serviço-do-líder>` e enviar outra tarefa: o cliente redescobre a outra réplica |

---

# Relatório técnico

## 1. Interface do middleware e transparências

O cliente (`cliente.py` ou a página `painel.html`, servida em `GET /`) usa uma interface pequena e uniforme: **submeter** (`POST
/tarefas`), **consultar estado e resultado** (`GET /tarefas/{id}`), **listar**
(`GET /tarefas`), **pedir migração** (`POST /tarefas/{id}/migrar`) e **ver o
cluster** (`GET /cluster`).

| Transparência | Como é obtida |
|---|---|
| Acesso | A mesma operação serve para código Python ou para o programa legado `bc`, e o cliente recebe JSON nos dois casos. |
| Localização | O cliente nunca sabe o endereço nem a quantidade de workers: eles não têm endereço, só puxam tarefas da fila. O coordenador é achado pelo **nome** `/sd/lider` no etcd. |
| Migração | A tarefa pode trocar de worker (até de arquitetura) e o cliente continua com o mesmo id e o mesmo resultado. |
| Falhas | Se um worker cai, a tarefa volta para a fila e outro continua do checkpoint. Se o líder cai, a réplica é eleita e o cliente repete a chamada sozinho. |

**Interceptador:** no `coordenador.py`, um middleware do FastAPI passa por
**todas** as chamadas e registra origem, rota, código de resposta e tempo
(linhas `[interceptador] ...` no log do coordenador).

**Wrapper:** a função `bc()` do `worker.py` integra o programa legado de linha
de comando `bc`. Ela converte a expressão recebida em entrada do programa, roda
o `bc -l` e devolve a saída como resultado da tarefa. Para o cliente, é um
serviço como outro qualquer.

## 2. Comunicação cliente ↔ coordenador (RPC)

**Tecnologia:** API REST com **FastAPI**.

**Por que REST:** é simples de entender, não precisa compilar arquivo de
interface (como o `.proto` do gRPC) e dá para testar pelo navegador em
<http://localhost:9001/docs>.

**Como a interface foi definida:** pelas rotas do FastAPI e pela classe
`NovaTarefa` (Pydantic). O FastAPI gera a especificação OpenAPI a partir delas.

**Empacotamento dos parâmetros:** os parâmetros são serializados em **JSON**
no corpo da requisição HTTP. O FastAPI desserializa o JSON e valida os tipos
com o Pydantic (se vier errado, responde 422); a resposta também volta em
JSON. O código da tarefa viaja como texto, que não depende de arquitetura.

**Operação assíncrona:** `POST /tarefas` responde **202** com o id
após gravar a tarefa e a publicação pendente no etcd, sem esperar o RabbitMQ
nem a execução. O cliente assina o exchange `eventos` do RabbitMQ antes de
enviar e é **notificado** quando chega o evento
`concluida` ou `falhou` daquela tarefa.

## 3. Comunicação orientada a mensagens (RabbitMQ)

- **Fila `tarefas`** (durável, mensagens persistentes): leva as tarefas aos
  workers. Se nenhum worker estiver ligado, as tarefas ficam guardadas até um
  aparecer (**desacoplamento no tempo**). Cada worker pega uma por vez
  (`prefetch_count=1`) e só confirma no fim.
- **Publicação recuperável:** a tarefa e a pendência de publicação são
  gravadas juntas no etcd. O líder tenta publicar as pendências e as remove
  apenas depois da confirmação do RabbitMQ. Se o líder ou o RabbitMQ cair,
  um líder ativo tenta novamente. A republicação durante migração também
  precisa ser confirmada antes de o worker confirmar a entrega original.
- **Exchange `eventos`** (tipo *topic*, publicação/assinatura): o coordenador
  publica `recebida` e os workers publicam `em_execucao`, `migrada`,
  `concluida` e `falhou`. O coordenador líder consome pela fila durável
  `estados`; clientes CLI e `python cliente.py painel` usam filas temporárias.
  O painel HTML não assina o RabbitMQ: ele consulta periodicamente a API do
  coordenador.

### Classificação dos fluxos

| Fluxo | Sincronismo | Persistência | Granularidade |
|---|---|---|---|
| Cliente CLI → etcd: descobrir o líder | Síncrona | Requisição transiente; registro do líder expira pelo lease | Discreta |
| Cliente → coordenador: `POST /tarefas` | Síncrona (espera o 202), mas assíncrona em relação à execução | Transiente | Discreta |
| Cliente ou painel HTML → coordenador: consultas `GET` e pedido de migração | Síncrona | Transiente | Discreta |
| Coordenador → etcd: gravar tarefa e publicação pendente em uma transação | Síncrona | Dados armazenados no volume do etcd | Discreta |
| Coordenador → worker: fila `tarefas` | Assíncrona | Persistente | Discreta |
| Worker → fila `tarefas`: devolução para migração | Assíncrona | Fila durável e mensagem persistente | Discreta |
| Coordenador e workers → assinantes: exchange `eventos` | Assíncrona | Persistente para o líder (fila `estados`); transiente para clientes CLI e painel CLI (filas temporárias) | Discreta |
| Cliente CLI → RabbitMQ: criação da fila e assinatura | Síncrona | Transiente: fila exclusiva e temporária | Discreta |
| RabbitMQ → cliente CLI: notificações | Assíncrona | Transiente: fila temporária | Discreta |
| Coordenador → etcd: consultar e gravar tarefas e pedidos de migração | Síncrona | Requisição transiente; dados armazenados no etcd | Discreta |
| Coordenadores → etcd: eleição de líder | Síncrona | Requisição transiente; registro associado a lease | Discreta |
| Worker → etcd: checkpoints e consulta de pedidos de migração | Síncrona | Requisição transiente; dados armazenados no etcd | Discreta |
| Nós → etcd: registro de coordenadores e workers | Síncrona | Requisição transiente; registro associado a lease | Discreta |
| Nós → etcd: renovação de lease | Síncrona, periódica | Transiente (expira) | Discreta |
| Worker ↔ sandbox: linhas no stdin/stdout | Síncrona | Transiente | Fluxo |

Na tabela, a persistência de uma requisição HTTP é distinta da persistência dos
dados que ela grava. O Compose usa volumes para `/etcd-data` e os dados do
RabbitMQ. O sistema oferece entrega **ao menos uma vez** para tarefas aceitas,
desde que esses volumes permaneçam disponíveis e os serviços se recuperem.
Uma falha após a confirmação de publicação e antes da remoção da pendência pode
causar reentrega; tarefas com efeitos externos devem ser idempotentes. Uma
tarefa já registrada como concluída não é executada novamente ao ser entregue
depois da conclusão, mas execuções simultâneas duplicadas ainda são possíveis.
Perda ou corrupção dos volumes, exclusão de dados e falhas irreparáveis do
único nó de armazenamento estão fora dessa garantia. Não use
`docker compose down -v` se precisar preservar os dados.

Para executar os testes de durabilidade:

```
python -m unittest discover -s testes -v
```

## 4. Virtualização e heterogeneidade

| Worker | Virtualização | Interface que imita | Isolamento | Custo de inicialização |
|---|---|---|---|---|
| `executor-linux-amd64-1/2` | Contêiner Docker (receita no `Dockerfile`, limites `cpus: 0.5` e `mem_limit: 256m`) | Chamadas de sistema do Linux (usa o kernel do hospedeiro, com namespaces e cgroups) | Alto: processos, rede e arquivos separados; CPU e memória limitadas | Mediana de 1,79 s até o registro no etcd |
| `executor-linux-arm64` | Contêiner `linux/arm64` emulado pelo QEMU | Conjunto de instruções ARM64 (cada instrução é traduzida para x86) | Igual ao contêiner | Mediana de 12,20 s até o registro no etcd |
| Worker Windows | Máquina virtual de processo: cada tarefa roda num interpretador Python isolado (`python -I sandbox.py`) | Chamadas de biblioteca / bytecode Python | Menor: processo e diretório separados, sem contêiner | Mediana de 266 ms para iniciar o sandbox, executar e sair |

**Medição em 29/11/2026:** em uma máquina Windows com Docker Desktop em
`x86_64`, foram feitas três inicializações de cada contêiner já construído. O
tempo vai do comando `docker start` até o registro do worker no etcd; não
inclui a construção da imagem e não garante que o worker já esteja consumindo
mensagens. No Windows, foram executadas sete tarefas triviais diretamente com
`python -I sandbox.py` (Python 3.15.2), medindo o processo completo. Essa
medição não inclui a inicialização nem o registro do worker Windows, portanto
não é diretamente equivalente à dos contêineres. Os valores variam conforme a
máquina e a carga.

O mesmo código roda nos três porque viaja como texto Python e o estado como
JSON, formatos que não dependem do processador. O `Dockerfile` é um só; o
Compose o constrói para `amd64` e para `arm64`.

## 5. Migração de código e checkpoint

- **Mobilidade fraca:** a mensagem leva o **código** e os **dados de
  entrada**. O worker cria um interpretador novo e executa `run(entrada,
  estado, checkpoint)` desde o início da função.
- **Checkpoint:** a tarefa chama `checkpoint(estado)` de tempos em tempos. O
  worker grava esse estado no etcd em `/sd/checkpoints/<id>`. Ao retomar,
  `run` recebe o estado salvo e continua de onde parou.
- **Worker desligado:** como o *ack* só acontece no fim, quando a conexão do
  worker cai o RabbitMQ devolve a mensagem à fila. Outro worker a recebe, vê o
  checkpoint de outro worker, publica `migrada` e continua.
- **Worker sobrecarregado ou pedido manual:** a cada checkpoint o worker
  verifica a carga da máquina (`LIMITE_CARGA`) e a chave `/sd/migrar/<id>`
  (criada por `cliente.py migrar`). Se precisar sair, encerra o sandbox e
  republica a tarefa marcada para que outro worker a pegue.
- **Ambientes heterogêneos e recursos locais:** o checkpoint é JSON, então um
  estado salvo no x86 é lido no ARM. O diretório temporário da tarefa não
  migra, e por isso tudo o que importa deve estar no estado. As conexões com o
  RabbitMQ e o etcd são do worker; o worker de destino usa as dele.
- Perde-se apenas o trabalho feito depois do último checkpoint. A migração de
  contêiner ou VM inteira (bônus) não foi feita.

## 6. Nomeação e coordenação (etcd)

**Estrutura de chaves:**

```
/sd/lider                  coordenador líder {nome, url}   lease de 5 s
/sd/coordenadores/<nome>   coordenadores vivos              lease de 5 s
/sd/workers/<nome>         workers vivos {arquitetura, ...} lease de 10 s
/sd/tarefas/<id>           estado, histórico e resultado da tarefa
/sd/publicacoes/<id>       tarefa aguardando confirmação de publicação
/sd/checkpoints/<id>       último checkpoint {estado, worker}
/sd/migrar/<id>            pedido de migração
```

**Tempo de expiração das sessões:** cada nó registra sua chave presa a um
*lease* e o renova a cada TTL/3. Se o processo morrer, o lease vence (10 s
para workers, 5 s para coordenadores) e o etcd apaga a chave sozinho. É assim
que o sistema percebe que um nó caiu. Os workers não têm endereço fixo: só se
registram e consomem a fila.

**Eleição:** a cada segundo, a réplica que não é líder tenta uma transação
atômica do etcd: *"crie `/sd/lider` somente se ela não existir"*, presa a um
lease de 5 s. Só uma consegue, e ela é a líder enquanto renovar o lease. Se a
líder cair, o lease vence, a chave some e a outra réplica vence a próxima
tentativa. Se a líder perder contato com o etcd, ela deixa de se considerar
líder. Só a líder aceita novas tarefas; a outra responde 503 e o cliente busca
o líder de novo.

## 7. Bibliotecas e ferramentas

| Ferramenta | Uso |
|---|---|
| Python 3.12 (contêineres) / 3.8+ (Windows) | Linguagem |
| HTML + JavaScript puro | Interface visual (sem bibliotecas) |
| FastAPI + uvicorn | API REST do coordenador |
| pika | Cliente do RabbitMQ (AMQP) |
| requests | HTTP para o coordenador e para a API JSON do etcd |
| RabbitMQ 3.13 | Filas persistentes e publicação/assinatura |
| etcd 3.5 | Serviço de nomes, leases, eleição e checkpoints |
| Docker + Docker Compose | Contêineres, limites e subida coordenada |
| QEMU (incluso no Docker Desktop) | Emulação ARM64 |
| bc | Programa legado integrado pelo wrapper |
