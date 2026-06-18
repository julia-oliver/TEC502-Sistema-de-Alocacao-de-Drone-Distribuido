# Sistema Distribuído de Drones — Estreito de Ormuz

Sistema distribuído para coordenação de uma frota autônoma de drones de monitoramento marítimo com **registro imutável de missões em blockchain**. A aplicação integra dispositivos distribuídos (brokers, drones e clientes) conectados em **anel lógico com token**, operando sobre comunicação via **UDP (descoberta e telemetria)** e **TCP (token, comandos e requisições)**, com concorrência baseada em **threads**.

---

# Arquitetura do Sistema

O sistema é composto por quatro componentes principais:

- **Broker** — Nó gerenciador de setor. Forma um anel lógico com os demais brokers e circula um token para coordenar a alocação global de drones sem ponto central de falha. Cada broker opera junto a um **validador Besu** próprio.
- **Drone** — Unidade autônoma de monitoramento. Descobre brokers via broadcast UDP, aguarda comandos TCP e executa missões simuladas.
- **Client** — Companhia contratante de missões. Possui uma **carteira Ethereum** com créditos pré-alocados, assina transações de débito localmente e envia ao broker para repasse à rede QBFT.
- **Web3Client** — Módulo interno dos brokers. Encapsula toda comunicação com o validador Besu local: verificação de saldo, retransmissão de transações assinadas e registro de laudos de missão.

## Estrutura do Projeto

```
sistema_drones/
├── broker/
│   ├── broker.py          # Gerenciador de setor com token ring e alocação global
│   ├── web3_client.py     # Wrapper de comunicação com o nó Besu local
│   └── Dockerfile
├── drone/
│   ├── drone.py           # Unidade autônoma de voo e missão
│   └── Dockerfile
├── client/
│   ├── client.py          # Companhia contratante com carteira Ethereum
│   └── Dockerfile
├── qbft-network/
│   ├── genesis.json       # Bloco gênese da rede QBFT
│   └── keys/              # Chaves P2P dos validadores Besu 
├── wallets.json           # Carteiras e chaves privadas de brokers e clientes
└── docker-compose.yml     # Orquestração completa: 4 validadores, 4 brokers, 4 clientes, 8 drones
```

---

# Requisitos e Pacotes

O sistema foi desenvolvido em **Python 3.9+**. A camada de aplicação utiliza exclusivamente bibliotecas nativas; a camada blockchain depende de `web3.py`.

### Dependências da Aplicação (Nativas)

- `socket` — Comunicação de rede (UDP para descoberta/telemetria, TCP para token/comandos)
- `threading` — Gerenciamento de múltiplas tarefas paralelas por nó
- `json` — Serialização de mensagens entre componentes
- `argparse` — Tratamento de argumentos de linha de comando
- `logging` — Registro estruturado de eventos e depuração
- `random` — Simulação estocástica de missões e ocorrências
- `time` — Controle de temporização e relógios lógicos

### Dependências da Camada Blockchain

- `web3` — Comunicação com nós Besu via JSON-RPC (verificação de saldo, envio de transações, registro de laudos)

### Dependências de Infraestrutura

- **Docker & Docker Compose** — Necessários para execução conteinerizada e isolada de cada nó
- **Hyperledger Besu** — Cliente Ethereum usado como validador QBFT

---

# Componentes

### broker.py

Gerenciador de setor e nó do anel lógico. Anuncia sua presença via **UDP broadcast**, coleta anúncios dos pares, mantém a topologia do anel e circula um **token TCP** entre os brokers. Quem segura o token possui autoridade global para alocar drones, resolvendo requisições pela ordem de urgência e pelo relógio de Lamport como critério de desempate. Ao finalizar uma missão, aciona o `Web3Client` para cobrar o débito do cliente e registrar o laudo no ledger.

**Threads:**
- `broker_announce` — Envia broadcast UDP periódico para anunciar presença na rede
- `broker_listener` — Coleta anúncios de outros brokers e reconstrói o anel ao detectar mudanças
- `token_server` — Servidor TCP que recebe o token circulante do predecessor no anel
- `heartbeat_recv` — Recebe pings UDP dos pares para monitoramento de saúde
- `heartbeat_send` — Envia pings UDP periódicos ao sucessor no anel
- `drone_updates` — Escuta atualizações UDP dos drones (ocupação, liberação, heartbeat)
- `drone_reaper` — Remove periodicamente drones que pararam de sinalizar
- `requests` — Servidor TCP que recebe requisições dos clientes e as enfileira localmente

**Portas por broker (exemplo: broker-1 com `--tport 6011 --rport 7001`):**

| Porta | Protocolo | Uso |
|-------|-----------|-----|
| `tport` (ex: 6011) | TCP | Recepção do token do anel |
| `tport + 1` (ex: 6012) | UDP | Recepção de telemetria/atualizações dos drones |
| `tport + 200` (ex: 6211) | UDP | Recepção de heartbeats dos pares |
| `rport` (ex: 7001) | TCP | Recepção de requisições dos clientes |
| `50000` | UDP | Broadcast de anúncio e descoberta |

---

### web3_client.py

Módulo interno do broker responsável por toda a comunicação com o **validador Besu local**. Inicializa a conexão via HTTP JSON-RPC com retentativas automáticas e mantém uma thread de **descoberta automática de peers** entre validadores via broadcast UDP (protocolo `admin_addPeer`).

**Métodos principais:**
- `verificar_saldo(endereco)` — Retorna o saldo em Ether de uma carteira
- `tem_saldo_suficiente(endereco)` — Verifica se o cliente possui créditos para ao menos uma missão (0,01 ETH)
- `enviar_transacao_assinada(raw_tx_hex)` — Retransmite transações de débito pré-assinadas pelos clientes
- `registrar_laudo(dados_laudo)` — Grava o laudo técnico da missão como dado imutável no ledger, assinado pela chave do broker

**Variáveis de ambiente:**

| Variável | Padrão | Descrição |
|----------|--------|-----------|
| `LEDGER_URL` | `http://127.0.0.1:8545` | Endpoint JSON-RPC do validador Besu local |
| `CHAIN_ID` | `1337` | ID da rede privada QBFT |
| `BROKER_CARTEIRA` | — | Endereço Ethereum do broker (assina laudos) |
| `BROKER_PRIVKEY` | — | Chave privada do broker |
| `BESU_PUBKEY_FILE` | `/besu/key.pub` | Caminho da chave pública P2P do validador |
| `BESU_P2P_PORT` | `30303` | Porta P2P do validador local |

---

### drone.py

Unidade autônoma de voo. Descobre os brokers passivamente via broadcast UDP, mantém sua tabela de nós ativos com TTL e expõe um **servidor TCP** para receber ordens de missão. Ao ser alocado, simula o tempo de voo (8–15 s) e notifica os brokers ao concluir, liberando o recurso para nova alocação.

**Threads:**
- `broker_listener` — Intercepta broadcasts UDP dos brokers e mantém mapa de nós ativos
- `register` — Aguarda a descoberta do primeiro broker e envia heartbeats periódicos (30 s)
- `cmd_server` — Servidor TCP que recebe ordens de missão dos brokers
- `status` — Exibe o panorama de saúde do container a cada 5 s

**Porta por drone (exemplo: drone-001 com `--porta 8001`):**

| Porta | Protocolo | Uso |
|-------|-----------|-----|
| `porta` (ex: 8001) | TCP | Recepção de comandos de missão |
| `50000` | UDP | Escuta de broadcasts dos brokers |

---

### client.py

Companhia contratante de missões de vigilância. Descobre brokers via broadcast UDP, assina transações de débito **localmente** (sem expor a chave privada à rede) e as envia ao broker para repasse à rede QBFT. Implementa **failover automático** para qualquer broker disponível caso o preferido esteja inacessível.

**Modos de operação:**
- **Automático** (padrão) — Gera e envia requisições de missão periodicamente
- **Manual** (`--manual`) — Aguarda entrada do usuário via stdin para disparar cada missão

**Ocorrências simuladas:**

| Ocorrência | Urgência |
|------------|----------|
| Sinal de socorro detectado | 1 (Crítica) |
| Detecção de objeto não identificado | 2 |
| Suspeita de bloqueio de rota | 3 |
| Risco ambiental detectado | 4 |
| Replanejamento de tráfego | 5 (Baixa) |

---

## Rede Blockchain QBFT (Hyperledger Besu)

A rede privada é composta por **4 validadores** (um por broker/máquina), executando o protocolo de consenso **QBFT (Quorum Byzantine Fault Tolerance)**. Isso garante finalidade de bloco imediata e tolerância à falha de até 1 validador (f = 1, n = 4).

**Carteiras pré-alocadas no bloco gênese (clientes — saldo inicial: ~10.000 ETH cada):**

| Cliente | Endereço |
|---------|----------|
| client-1 | `0x33Fecb2A5213611aCD7b8B4F5ca90B27b8B3BbCc` |
| client-2 | `0xB5AFDd94d3b4A9afbBf870f4610DD0E0A021e76d` |
| client-3 | `0x73be05CA640B15d47eBc680a546279ec9A8fE2B9` |
| client-4 | `0x1F95CA734317FEFbfb00E4dE6E49493285922494` |

**Carteiras dos brokers (saldo inicial: 0 ETH — apenas recebem débitos e assinam laudos):**

| Broker | Endereço |
|--------|----------|
| broker-1 | `0xab1E0a8F39cdC730FD05CeC35eb47E98E829A9E0` |
| broker-2 | `0xfc8D75515f33049aE4B2c82505674dE58aeDf72d` |
| broker-3 | `0xfeB96746cF6252702dD73cFB2ce02bfe2E586Af5` |
| broker-4 | `0x1168C969894FedF9fE66a1F177634fd076a1787C` |

---

## Portas Globais

| Porta | Protocolo | Uso |
|-------|-----------|-----|
| `50000` | UDP | Broadcast de anúncio e descoberta (todos os componentes) |
| `50010` | UDP | Descoberta automática de peers Besu entre validadores |
| `8545–8548` | TCP (HTTP) | JSON-RPC dos validadores Besu (broker-1..4) |
| `30303–30306` | TCP/UDP | P2P do protocolo devp2p entre validadores Besu |

---

## Mecanismo de Coordenação — Token Ring

A exclusão mútua global é garantida pelo **algoritmo de Token Ring**:

1. Um único token circula entre os brokers em ordem de ID.
2. Apenas o broker que segura o token pode alocar drones.
3. O token carrega o **estado global dos drones** e as **filas de requisição de todos os brokers**.
4. A alocação prioriza: **menor urgência numérica → menor clock de Lamport** (desempate).
5. Se um broker cai, o predecessor detecta a falha de heartbeat e passa o token ao próximo nó disponível.

## Mecanismo Financeiro — Blockchain QBFT

1. Antes de contratar uma missão, o broker verifica se o cliente possui **saldo ≥ 0,01 ETH** via `tem_saldo_suficiente()`.
2. O cliente assina localmente a transação de débito com sua **chave privada** e envia o `raw_tx` ao broker.
3. O broker repassa a transação à rede QBFT via `enviar_transacao_assinada()`, aguardando confirmação em bloco (até 30 s).
4. Após a conclusão da missão, o broker grava o **laudo técnico** (drone, cliente, resultado) como dado imutável no campo `data` de uma transação assinada pela própria chave do broker via `registrar_laudo()`.
5. Todos os 4 validadores QBFT replicam e finalizam os blocos — **não há ponto central de falha** no ledger.

---

# Como Executar

## Pré-requisitos

```bash
# Instalar dependências Python (nos containers, via Dockerfile)
pip install web3

# Garantir que as chaves Besu estão geradas em:
# ./qbft-network/keys/broker-{1..4}/key   (chave privada P2P)
# ./qbft-network/keys/broker-{1..4}/key.pub (chave pública P2P)
```

## Execução com Docker Compose (Máquina Única)

O `docker-compose.yml` define todos os serviços. O `network_mode: host` é necessário para que o broadcast UDP funcione corretamente entre os containers.

**1. Construir todas as imagens**
```bash
docker compose build
```

**2. Subir todos os serviços**
```bash
docker compose up
```

Isso inicializa os 4 validadores Besu, 4 brokers, 4 clientes e 8 drones simultaneamente.

**3. Subir apenas um subconjunto**
```bash
docker compose up besu-broker-1 broker-1 client-1 drone-001 drone-002
```

**4. Usar o modo manual de um cliente**
```bash
docker compose run --rm -it client-1-manual
```

---

## Execução Distribuída em Múltiplos Computadores

Para uma emulação realista com containers em máquinas distintas no laboratório, o mesmo `docker-compose.yml` é usado em todas as máquinas, subindo apenas os serviços locais.

**1. Construir as imagens em cada máquina**
```bash
docker compose build
```

**2. Subir os serviços desejados em cada máquina**

Máquina 1 (Broker 1 + Validador 1 + Cliente 1 + Drones 1–2):
```bash
docker compose up -d besu-broker-1 broker-1 client-1 drone-001 drone-002
```

Máquina 2 (Broker 2 + Validador 2 + Cliente 2 + Drones 3–4):
```bash
docker compose up -d besu-broker-2 broker-2 client-2 drone-003 drone-004
```

Máquina 3 (Broker 3 + Validador 3 + Cliente 3 + Drones 5–6):
```bash
docker compose up -d besu-broker-3 broker-3 client-3 drone-005 drone-006
```

Máquina 4 (Broker 4 + Validador 4 + Cliente 4 + Drones 7–8):
```bash
docker compose up -d besu-broker-4 broker-4 client-4 drone-007 drone-008
```
