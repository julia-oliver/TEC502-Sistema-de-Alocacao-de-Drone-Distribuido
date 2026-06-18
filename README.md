# Sistema Distribuído de Drones — Estreito de Ormuz
 
Sistema distribuído para coordenação de uma frota autônoma de drones de monitoramento marítimo. A aplicação simula dispositivos distribuídos (brokers, drones e sensores) conectados em **anel lógico com token**, operando sobre comunicação via **UDP (descoberta e telemetria)** e **TCP (token, comandos e requisições)**, com concorrência baseada em **threads**.
 
---
 
# Contexto do Problema
 
Em razão da instabilidade no Estreito de Ormuz, uma força-tarefa tecnológica foi organizada para coordenar uma infraestrutura distribuída de monitoramento marítimo. A área operacional é dividida em **setores**, cada um gerenciado por um **Broker**. Os sensores detectam ocorrências críticas (embarcação à deriva, bloqueio de rota, objeto não identificado, etc.) e solicitam drones para investigação.
 
Os **drones são um recurso compartilhado** entre todos os setores — qualquer broker pode alocar qualquer drone disponível, desde que respeite as garantias de exclusão mútua e prioridade global por urgência.
 
---
 
# Arquitetura do Sistema
 
O sistema é composto por três componentes principais:
 
- **Broker** — Nó gerenciador de setor. Forma um anel lógico com os demais brokers e circula um token para coordenar a alocação global de drones sem ponto central de falha.
- **Drone** — Unidade autônoma de monitoramento. Descobre brokers via broadcast UDP, aguarda comandos TCP e executa missões simuladas.
- **Sensor** — Dispositivo de detecção. Gera ocorrências aleatórias e as envia ao seu broker preferido via TCP, com suporte a failover automático.
## Estrutura do Projeto
 
```
sistema_drones/
├── broker/
│   ├── broker.py          # Gerenciador de setor com token ring e alocação global
│   └── Dockerfile
├── drone/
│   ├── drone.py           # Unidade autônoma de voo e missão
│   └── Dockerfile
├── sensor/
│   ├── sensor.py          # Detector de ocorrências marítimas
│   └── Dockerfile
└── docker-compose.yml     # Orquestração dos 4 brokers, 8 drones e 8 sensores
```
 
---
 
# Requisitos e Pacotes
 
O sistema foi desenvolvido em **Python 3.9+** utilizando exclusivamente bibliotecas nativas, garantindo portabilidade e ausência de dependências externas em tempo de execução.
 
### Dependências Nativas
 
- `socket` — Comunicação de rede (UDP para descoberta/telemetria, TCP para token/comandos)
- `threading` — Gerenciamento de múltiplas tarefas paralelas por nó
- `json` — Serialização de mensagens entre componentes
- `argparse` — Tratamento de argumentos de linha de comando
- `logging` — Registro estruturado de eventos e depuração
- `random` — Simulação estocástica de missões e ocorrências
- `time` — Controle de temporização e relógios lógicos
### Dependências de Infraestrutura
 
- **Docker & Docker Compose** — Necessários para execução conteinerizada e isolada de cada nó da rede
---
 
# Componentes
 
### broker.py
 
Gerenciador de setor e nó do anel lógico. Anuncia sua presença via **UDP broadcast**, coleta anúncios dos pares, mantém a topologia do anel e circula um **token TCP** entre os brokers. Quem segura o token possui autoridade global para alocar drones, resolvendo requisições pela ordem de urgência e pelo relógio de Lamport como critério de desempate.
 
**Threads:**
- `broker_announce` — Envia broadcast UDP periódico para anunciar presença na rede
- `broker_listener` — Coleta anúncios de outros brokers e reconstrói o anel ao detectar mudanças
- `token_server` — Servidor TCP que recebe o token circulante do predecessor no anel
- `heartbeat_recv` — Recebe pings UDP dos pares para monitoramento de saúde
- `heartbeat_send` — Envia pings UDP periódicos ao sucessor no anel
- `drone_updates` — Escuta atualizações UDP dos drones (ocupação, liberação, heartbeat)
- `drone_reaper` — Remove periodicamente drones que pararam de sinalizar
- `requests` — Servidor TCP que recebe requisições dos sensores e as enfileira localmente
  
**Portas por broker (exemplo: broker-1 com `--tport 6001 --rport 7001`):**
 
| Porta | Protocolo | Uso |
|-------|-----------|-----|
| `tport` (ex: 6001) | TCP | Recepção do token do anel |
| `tport + 1` (ex: 6002) | UDP | Recepção de telemetria/atualizações dos drones |
| `tport + 200` (ex: 6201) | UDP | Recepção de heartbeats dos pares |
| `rport` (ex: 7001) | TCP | Recepção de requisições dos sensores |
| `50000` | UDP | Broadcast de anúncio e descoberta |
 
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
 
### sensor.py
 
Detector de ocorrências marítimas. Gera eventos aleatórios com diferentes níveis de urgência (1–5) e os envia ao seu broker preferido via TCP. Implementa **failover automático** para qualquer outro broker disponível caso o preferido esteja indisponível, e **failback** ao retorno do nó original. Utiliza **relógio de Lamport** para carimbar os pedidos.
 
**Ocorrências simuladas:**
 
| Ocorrência | Urgência |
|------------|----------|
| Sinal de socorro detectado | 1 (Crítica) |
| Detecção de objeto não identificado | 2 |
| Suspeita de bloqueio de rota | 3 |
| Risco ambiental detectado | 4 |
| Replanejamento de tráfego | 5 (Baixa) |
 
**Threads:**
- `broker_listener` — Mapeia brokers via broadcast UDP e gerencia failback ao preferido
- `detect` — Loop principal de detecção e envio de ocorrências
- `status` — Exibe métricas de envio e integridade a cada 5 s
---
 
## Portas Globais
 
| Porta | Protocolo | Uso |
|-------|-----------|-----|
| `50000` | UDP | Broadcast de anúncio e descoberta (todos os componentes) |
 
---
 
## Fluxo de Comunicação
 
```
Sensor  --[TCP requisição]--------> Broker (rport)
Drone   --[UDP telemetria/HB]------> Broker (tport+1)
Broker  --[UDP broadcast]----------> Drone / Sensor / Broker  (descoberta)
Broker  --[UDP heartbeat]----------> Broker par (tport+200)
Broker  --[TCP token]--------------> Broker sucessor (tport)
Broker  --[TCP comando MISSAO]-----> Drone (porta do drone)
```
 
---
 
## Mecanismo de Coordenação — Token Ring
 
A exclusão mútua global é garantida pelo **algoritmo de Token Ring**:
 
1. Um único token circula entre os brokers em ordem de ID.
2. Apenas o broker que segura o token pode alocar drones.
3. O token carrega o **estado global dos drones** e as **filas de requisição de todos os brokers**.
4. A alocação prioriza: **menor urgência numérica → menor clock de Lamport** (desempate).
5. Se um broker cai, o predecessor detecta a falha de heartbeat e passa o token ao próximo nó disponível.
---
 
# Como Executar
 
## Execução com Docker Compose
 
O `docker-compose.yml` define todos os 20 serviços. O `network_mode: host` é necessário para que o broadcast UDP funcione corretamente entre os containers.
 
**1. Construir todas as imagens**
```bash
docker compose build
```
 
**2. Subir todos os serviços**
```bash
docker compose up
```
 
Isso inicializa os 4 brokers, 8 drones e 8 sensores simultaneamente.
 
**3. Subir apenas um subconjunto**
```bash
docker compose up broker-1 broker-2 drone-001 drone-002 sensor-1a sensor-1b
```
 
---
 
## Execução Distribuída em Múltiplos Computadores
 
Para uma emulação realista com containers em máquinas distintas no laboratório:
 
**1. Construir as imagens em cada máquina**
```bash
docker compose build
```
 
**2. Subir os serviços desejados em cada máquina**
 
Máquina A (Broker 1 + Broker 2 + Drones 1–4):
```bash
docker compose up broker-1 broker-2 drone-001 drone-002 drone-003 drone-004
```
 
Máquina B (Broker 3 + Broker 4 + Drones 5–8):
```bash
docker compose up broker-3 broker-4 drone-005 drone-006 drone-007 drone-008
```
 
Máquina C (Sensores):
```bash
docker compose up sensor-1a sensor-1b sensor-2a sensor-2b sensor-3a sensor-3b sensor-4a sensor-4b
```
