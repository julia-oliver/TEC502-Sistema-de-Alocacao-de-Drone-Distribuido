import argparse
import json
import logging
import os
import socket
import threading
import time

# ── Integração com Ledger Distribuído (rede Besu QBFT — 4 validadores) ────────
try:
    from web3_client import Web3Client
    _WEB3_DISPONIVEL = True
except ImportError:
    _WEB3_DISPONIVEL = False

# ── Constantes do Sistema ─────────────────────────────────────────────────────

HEARTBEAT_INTERVAL  = 2.0  # Intervalo de ping entre vizinhos do anel
DRONE_MAX_AGE       = 45.0 # Tempo máximo sem sinal UDP para considerar drone morto
DRONE_REAP_INTERVAL = 5.0  # Frequência de checagem de drones caídos
PEER_REFRESH        = 3.0  # Frequência de anúncio do Broker
BROKER_TTL          = 15.0 # Tempo máximo sem anúncio para expirar um peer
                            # (idêntico ao BROKER_TTL de drone.py e client.py)
TOKEN_SEND_RETRY    = 2.0  # Tempo de espera ao falhar envio do token
TOKEN_DELIM         = b"\n" # Delimitador de mensagem do token TCP

BROKER_ANNOUNCE_PORT = 50000 # Porta global para descoberta passiva
BCAST_ADDR           = "255.255.255.255"
BROKER_CARTEIRA      = os.getenv("BROKER_CARTEIRA", "")  # Carteira Ethereum deste broker

# 1 crédito/moeda == 0.001 ETH  ->  0.01 ETH (custo de 1 missão) == 10 moedas.
CUSTO_MISSAO_MOEDAS = 10

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s  %(message)s",
    datefmt="%H:%M:%S",
)


class Broker:

    def __init__(self, broker_id: str, token_port: int, request_port: int):
        self.broker_id         = broker_id
        self.token_port        = token_port
        self.request_port      = request_port
        self.heartbeat_port    = token_port + 200
        self.drone_update_port = token_port + 1

        # Lock reentrante para consistência entre múltiplas threads internas
        self._lock = threading.RLock()

        # Estruturas do Anel Lógico
        self.known: dict[str, dict] = {} 
        self.ring:  list[str] = []       
        self.next:  dict | None = None   

        # Estado dos Recursos (Drones) e Requisições
        self.drones_local: dict[str, dict] = {}         
        self.drones_token: dict[str, dict] = {}         
        self.meus_drones_alocados: set[str] = set()     
        # Cache local dos dados da missão de cada
        # drone que ESTE broker mediou.
        self.missoes_mediadas: dict[str, dict] = {}
        self.queue:  list[dict] = []                    
        self.clock = 0                                  

        self.filas_token: dict[str, list] = {}          

        # Sinais de sincronização de fluxo
        self._token_event  = threading.Event()
        self._token_data:  dict | None = None
        self._server_ready = threading.Event()

        # Ledger distribuído (Besu — este broker fala apenas com seu próprio
        # validador local; não há nó mestre/compartilhado)
        if _WEB3_DISPONIVEL:
            self.ledger = Web3Client()
        else:
            self.ledger = None
            logging.getLogger(f"broker.{broker_id}").warning(
                "web3 não instalado — ledger desabilitado"
            )

        self.log = logging.getLogger(f"broker.{broker_id}")

    # ── Relógio de Lamport (Sincronização de Eventos) ─────────────────────────

    def _tick(self) -> int:
        """Incrementa o relógio local para novos eventos internos."""
        with self._lock:
            self.clock += 1
            return self.clock

    def _sync(self, received: int):
        """Ajusta o relógio com base no carimbo de tempo recebido da rede."""
        with self._lock:
            self.clock = max(self.clock, received) + 1

    # ── Gestão do Anel Lógico ─────────────────────────────────────────────────

    def _rebuild_ring(self):
        """Monta a topologia do anel ordenando os IDs e descobrindo o sucessor."""
        members = sorted(self.known.keys() | {self.broker_id})
        self.ring = members
        idx     = members.index(self.broker_id)
        next_id = members[(idx + 1) % len(members)]

        if next_id == self.broker_id:
            self.next = None
            return

        info = self.known.get(next_id)
        if info:
            self.next = {
                "id":         next_id,
                "host":       info["host"],
                "token_port": info["token_port"],
                "hb_port":    info["hb_port"],
            }

    def _wait_for_ring(self):
        """Bloqueia a execução inicial até haver nós suficientes no anel."""
        self.log.info("Aguardando peers para formar o anel...")
        while True:
            with self._lock:
                if len(self.ring) >= 2:
                    break
            time.sleep(1.0)
        self.log.info(f"Anel formado: {self.ring}")

    # ── Thread: broker_announce ───────────────────────────────────────────────

    def broker_announce(self):
        """Envia broadcasts periódicos em UDP para anunciar sua presença na rede."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)

        anuncio = json.dumps({
            "tipo":       "broker_announce",
            "id":         self.broker_id,
            "token_port": self.token_port,
            "req_port":   self.request_port,
        }).encode()

        while True:
            try:
                sock.sendto(anuncio, (BCAST_ADDR, BROKER_ANNOUNCE_PORT))
            except Exception as e:
                self.log.warning(f"Erro no broadcast de anúncio: {e}")
            time.sleep(PEER_REFRESH)

    # ── Thread: broker_listener ───────────────────────────────────────────────

    def broker_listener(self):
        """Coleta anúncios de outros brokers e remove os que pararam de responder."""
        self._server_ready.wait()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        sock.bind(("", BROKER_ANNOUNCE_PORT))
        sock.settimeout(PEER_REFRESH * 2)

        while True:
            try:
                data, addr = sock.recvfrom(512)
                pkt = json.loads(data.decode())

                if (pkt.get("tipo") == "broker_announce"
                        and pkt.get("id") != self.broker_id):
                    bid   = pkt["id"]
                    host  = addr[0]
                    tport = int(pkt["token_port"])
                    rport = int(pkt["req_port"])

                    with self._lock:
                        novo = bid not in self.known
                        self.known[bid] = {
                            "host":       host,
                            "token_port": tport,
                            "req_port":   rport,
                            "hb_port":    tport + 200,
                            "drone_port": tport + 1,
                            "ts":         time.time(),
                        }
                        if novo:
                            self.log.info(f"Broker {bid} descoberto via broadcast ({host})")
                            self._rebuild_ring()
                        else:
                            self.known[bid]["ts"] = time.time()

            except socket.timeout:
                # Varredura de brokers inativos (Timeout de anúncios)
                with self._lock:
                    mortos = [bid for bid, info in self.known.items()
                              if time.time() - info.get("ts", 0) > PEER_REFRESH * 3]
                    for bid in mortos:
                        self.log.warning(f"Broker {bid} parou de anunciar — removido")
                        del self.known[bid]
                    if mortos:
                        self._rebuild_ring()
            except Exception:
                pass

    # ── Thread: token_server (Recepção TCP) ───────────────────────────────────

    def token_server(self):
        """Servidor TCP dedicado a escutar a chegada do Token vindo do anel."""
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        srv.bind(("0.0.0.0", self.token_port))
        srv.listen(5)
        self.log.info(f"Token server TCP:{self.token_port}")
        self._server_ready.set()

        while True:
            try:
                conn, _ = srv.accept()
                threading.Thread(target=self._recv_token, args=(conn,), daemon=True).start()
            except Exception as e:
                self.log.error(f"Token server error: {e}")

    def _recv_token(self, conn: socket.socket):
        """Lê a string JSON do token da conexão TCP ativa e aciona o evento de posse."""
        try:
            buf = b""
            conn.settimeout(5.0)
            while True:
                chunk = conn.recv(4096)
                if not chunk:
                    break
                buf += chunk
                if TOKEN_DELIM in buf:
                    break
            if buf:
                line  = buf.split(TOKEN_DELIM)[0]
                token = json.loads(line.decode())
                self.log.info(
                    f"🔑 TOKEN RECEBIDO de {token.get('de', '?')} | "
                    f"{len(token.get('filas', {}))} fila(s) no anel | "
                    f"{len(token.get('drones', {}))} drone(s) no token "
                    f"— agora este broker possui o token e pode alocar"
                )
                with self._lock:
                    self._token_data = token
                self._token_event.set() # Notifica o loop principal do token
        except Exception as e:
            self.log.warning(f"Erro ao receber token: {e}")
        finally:
            conn.close()

    # ── Threads: Monitoramento de Falhas do Anel (Heartbeat UDP) ──────────────

    def heartbeat_recv(self):
        """Responde imediatamente com um 'pong' aos pings recebidos de vizinhos."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind(("0.0.0.0", self.heartbeat_port))
        while True:
            try:
                data, addr = sock.recvfrom(512)
                pkt = json.loads(data.decode())
                if pkt.get("tipo") == "ping":
                    resp = json.dumps({
                        "tipo":  "pong",
                        "id":    self.broker_id,
                        "nonce": pkt.get("nonce"),
                    })
                    sock.sendto(resp.encode(), addr)
            except Exception:
                pass

    def heartbeat_send(self):
        """Avalia ativamente a saúde do próximo nó. Se falhar, reconstrói o anel."""
        while True:
            time.sleep(HEARTBEAT_INTERVAL)
            with self._lock:
                nxt = self.next
            if not nxt:
                continue

            sucesso = False
            try:
                s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                s.settimeout(1.0)
                s.sendto(json.dumps({"tipo": "ping"}).encode(),
                         (nxt["host"], nxt["hb_port"]))
                s.recvfrom(512)
                sucesso = True
                s.close()
            except Exception:
                sucesso = False

            if not sucesso:
                self.log.warning(f"!!! Broker {nxt['id']} MORREU. Removendo do anel...")
                with self._lock:
                    if nxt["id"] in self.known:
                        del self.known[nxt["id"]]
                    self._rebuild_ring()

    # ── Thread: drone_updates (Estado de Telemetria Física) ───────────────────

    def drone_updates(self):
        """Capta pings UDP diretos dos drones para atualizar o dicionário físico local."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind(("0.0.0.0", self.drone_update_port))
        while True:
            try:
                data, _ = sock.recvfrom(2048)
                pkt = json.loads(data.decode())
                did = pkt["drone_id"]
                with self._lock:
                    self.drones_local[did] = {**pkt, "last_seen": time.time()}

                # ── Emissão de laudo ──────────────────
                if pkt.get("alocado") is False:
                    self._emitir_laudo_se_responsavel(did)
            except Exception:
                pass

    # ── Thread: drone_reaper (Tratamento de Quedas de Drones) ─────────────────

    def drone_reaper(self):
        """Gerencia falhas de hardware dos drones. Devolve missões órfãs se mediadas por ele."""
        while True:
            time.sleep(DRONE_REAP_INTERVAL)
            agora = time.time()
            with self._lock:
                para_remover = [
                    (did, info)
                    for did, info in self.drones_local.items()
                    if agora - info.get("last_seen", 0) > DRONE_MAX_AGE
                ]
                for did, info in para_remover:
                    self.log.warning(f"!!! Drone {did} PAROU. Removendo do broker local.")
                    token_info    = self.drones_token.get(did, {})
                    
                    # Checa se este nó assumiu a mediação contratual do drone caído
                    sou_mediador  = (token_info.get("broker_mediador") == self.broker_id
                                     or did in self.meus_drones_alocados)
                    estava_alocado = token_info.get("alocado") or did in self.meus_drones_alocados

                    if estava_alocado and sou_mediador:
                        cliente_orfao = token_info.get("cliente_atendido")
                        urgencia      = token_info.get("urgencia_original", 5)
                        orig          = token_info.get("originador_original", self.broker_id)
                        # Campos financeiros preservados na alocação — necessários para
                        # que a requisição recuperada passe pela validação de crédito
                        # caso passe novamente por _handle_request, e para o laudo.
                        carteira      = token_info.get("carteira_original", "")
                        tx_assinada   = token_info.get("tx_assinada_original", "")

                        if cliente_orfao:
                            self.log.error(
                                f"RECOV: Drone {did} caiu! Retornando cliente {cliente_orfao} "
                                f"para a fila do broker originador original: {orig}."
                            )

                            req_recuperada = {
                                "cliente_id":  cliente_orfao,
                                "urgencia":    int(urgencia),
                                "ocorrencia":  "Recuperado por queda de drone",
                                "clock":       self._tick(),
                                "originador":  orig,
                                "carteira":    carteira,
                                "tx_assinada": tx_assinada,
                            }

                            # Devolve para a fila correspondente (local ou remota no token)
                            if orig == self.broker_id:
                                self.queue.append(req_recuperada)
                            else:
                                if orig in self.filas_token:
                                    req_recuperada["ocorrencia"] = "Recuperado por queda de drone (Remoto)"
                                    self.filas_token[orig].append(req_recuperada)

                    self.meus_drones_alocados.discard(did)
                    self.missoes_mediadas.pop(did, None)
                    del self.drones_local[did]

    # ── Thread: requests (Interface com os Clientes) ─────────────────────────

    def requests(self):
        """Inicia servidor TCP para colher requisições disparadas pelos clientes."""
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("0.0.0.0", self.request_port))
        srv.listen(10)
        self.log.info(f"Requests TCP server porta {self.request_port}")
        while True:
            try:
                conn, _ = srv.accept()
                threading.Thread(target=self._handle_request, args=(conn,), daemon=True).start()
            except Exception as e:
                self.log.error(f"Erro no servidor de requests: {e}")

    def _handle_request(self, conn: socket.socket):
        """Processa o pacote de dados do cliente e o armazena com marcação Lamport."""
        try:
            data = conn.recv(4096).decode().strip()
            if not data:
                return
            pkt = json.loads(data)
            self._sync(pkt.get("ts", 0))

            # ── Verificação de Crédito (toda requisição é de uma empresa cliente) ──
            carteira = pkt.get("carteira")
            tx_assinada = pkt.get("tx_assinada")  # raw tx já assinada pelo cliente

            if not carteira or not tx_assinada:
                self.log.warning(
                    f"REJEITADO: requisição de {pkt.get('cliente_id')} sem "
                    f"carteira/transação assinada"
                )
                return

            if self.ledger and self.ledger.esta_conectado():
                if not self.ledger.tem_saldo_suficiente(carteira):
                    self.log.warning(
                        f"REJEITADO: cliente {pkt['cliente_id']} sem créditos "
                        f"(carteira={carteira[:12]}...)"
                    )
                    return  # Descarta sem enfileirar

                # Repassa ao validador local a transação assinada pelo cliente.
                # A própria rede QBFT valida nonce/saldo e rejeita duplo gasto —
                # este broker NUNCA assina em nome do cliente.
                tx_hash = self.ledger.enviar_transacao_assinada(tx_assinada)
                if not tx_hash:
                    self.log.warning(
                        f"REJEITADO: débito recusado pela rede (duplo gasto/saldo?) "
                        f"para {pkt['cliente_id']} (carteira={carteira[:12]}...)"
                    )
                    return
                self.log.info(
                    f"💰 RECEBIDO {CUSTO_MISSAO_MOEDAS} moedas de {pkt['cliente_id']} "
                    f"(carteira_origem={carteira[:12]}...)"
                )
                self.log.info(
                    f"💰 DÉBITO CONFIRMADO (pré-alocação) | cliente={pkt['cliente_id']} "
                    f"| carteira={carteira[:12]}... | tx={tx_hash[:16]}... "
                    f"— requisição enfileirada, aguardando o TOKEN do anel para ser alocada"
                )
            else:
                self.log.warning(
                    "Nó Besu local indisponível — aceitando requisição sem débito (modo degradado)"
                )

            req = {
                "cliente_id":  pkt["cliente_id"],
                "urgencia":   int(pkt.get("urgencia", 5)),
                "ocorrencia": pkt.get("ocorrencia", "N/A"),
                "clock":      self._tick(),
                "originador": self.broker_id,
                "carteira":   carteira,           # Preserva para o laudo
            }
            with self._lock:
                self.queue.append(req)
            self.log.info(f"Pedido registrado: {req['cliente_id']} | Fila: {len(self.queue)}")
        except Exception as e:
            self.log.warning(f"Erro ao receber pedido: {e}")
        finally:
            conn.close()

    # ── Ciclo de Vida do Consenso (Passagem de Bastão) ───────────────────────

    def token_loop(self):
        """Loop maestro. Controla a posse, o processamento e a regeneração do token."""
        self._server_ready.wait()
        self._wait_for_ring()

        with self._lock:
            sou_o_menor = self.ring[0] == self.broker_id

        # O nó com menor identificador cria o token inicial do ecossistema
        if sou_o_menor:
            self.log.info("Iniciando sistema: Gerando token inicial.")
            self._process_and_forward({"drones": {}, "filas": {}, "ts": self._tick(), "de": self.broker_id})

        while True:
            chegou = self._token_event.wait(timeout=50.0)

            if chegou:
                self._token_event.clear()
                with self._lock:
                    token = self._token_data
                    self._token_data = None
                if token:
                    self._process_and_forward(token)
            else:
                # Tratamento de Token Perdido (Eleição implícita)
                with self._lock:
                    self._rebuild_ring()
                    if not self.ring:
                        continue
                    sou_o_menor = (self.ring[0] == self.broker_id)

                if sou_o_menor:
                    self.log.error("ALERTA: Token perdido! Regenerando...")
                    self._process_and_forward({
                        "drones": dict(self.drones_local),
                        "filas": {self.broker_id: list(self.queue)},
                        "ts":     self._tick(),
                        "de":     self.broker_id,
                    })
                else:
                    self.log.warning("Token sumiu. Aguardando o menor ID regenerar...")

    def _process_and_forward(self, token: dict):
        """Mescla tabelas, executa alocações globais e encaminha o token ao vizinho."""
        self._sync(token.get("ts", 0))
        time.sleep(10.0) # Retenção artificial para observabilidade e logs

        with self._lock:
            self.drones_token = token.get("drones", {})
            self.filas_token  = token.get("filas", {})
            
            self.filas_token[self.broker_id] = list(self.queue)

            self.log.info(">>> [ENTRADA] Estado do Token recebido do anel:")
            self._print_drones_status()

            agora = time.time()

            # ── Limpa drones que sumiram operando sob nossa tutela imediata ──
            drones_a_limpar = [
                did for did in list(self.drones_token)
                if did in self.meus_drones_alocados and did not in self.drones_local
            ]
            for did in drones_a_limpar:
                self.log.warning(f"Drone {did} sob minha mediação caiu de imediato. Removendo do Token.")
                del self.drones_token[did]
                self.meus_drones_alocados.discard(did)
                self.missoes_mediadas.pop(did, None)


            # Varre a lista de drones que estão no Token para checar liberação e quedas
            for drone_id, info_token in list(self.drones_token.items()):
                mediador_atual = info_token.get("broker_mediador")
                status_local = self.drones_local.get(drone_id)

                # Regra de Queda: O drone sumiu do mapa UDP (Baseado no tempo limite do sinal)
                if not status_local or (agora - status_local.get("last_seen", 0) > DRONE_MAX_AGE):
                    if not info_token.get("alocado"):
                       continue 
                    
                    originador_original = info_token.get("originador_original")

                    if originador_original == self.broker_id:
                        self.log.warning(f"⚠️ Meu drone alocado ({drone_id}) caiu. Como fui eu quem atendi o cliente {info_token.get('cliente_atendido')}, vou reenfileirá-lo.")
                        
                        cliente_afetado = info_token.get("cliente_atendido")
                        if cliente_afetado:
                            req_recuperada = {
                                "cliente_id":  cliente_afetado,
                                "urgencia":   int(info_token.get("urgencia_original", 5)),
                                "ocorrencia":  "Recuperação: Drone anterior caiu",
                                "clock":       self._tick(), 
                                "originador":  self.broker_id, 
                                "carteira":    info_token.get("carteira_original", ""),
                                "tx_assinada": info_token.get("tx_assinada_original", "")
                            }
                            self.queue.append(req_recuperada)

                        del self.drones_token[drone_id]
                        self.meus_drones_alocados.discard(drone_id)
                        self.missoes_mediadas.pop(drone_id, None)
                    
                    else:
                        self.log.info(f"🕵️ Drone {drone_id} caiu, mas quem atendeu esse cliente foi {originador_original}. Deixando para ele resolver.")
                
                # Regra de Liberação: O drone está ativo no UDP e enviando sinal de "LIVRE"
                else:
                    # Se o drone está livre no UDP (independente de quem era o mediador antes),
                    # nós limpamos/sincronizamos o estado dele no token para a rede saber que está livre.
                    if status_local.get("alocado") is False:
                        self.drones_token[drone_id].update({
                            "alocado":             False,
                            "broker_mediador":     "---",
                            "cliente_atendido":    None,
                            "urgencia_original":   None,
                            "originador_original": None,
                            "carteira_original":   "",
                            "tx_assinada_original": ""
                        })

            # Garante que novos drones descobertos localmente via UDP entrem no Token
            for did, local in self.drones_local.items():
                if did not in self.drones_token:
                    if (agora - local.get("last_seen", 0) <= DRONE_MAX_AGE):
                        self.drones_token[did] = {
                            "drone_id":        local["drone_id"],
                            "porta":           local["porta"],
                            "alocado":         local["alocado"], 
                            "broker_mediador": local.get("broker", "---"),
                            "host":            local["host"],
                        }

            # ── Executa a distribuição focada puramente na urgência global ──
            self._try_allocate()

            # ── Espelha o estado lógico do Token de volta no cache UDP local ──
            for drone_id, info_token in self.drones_token.items():
                if drone_id in self.drones_local:
                    self.drones_local[drone_id].update({
                        "alocado":             info_token.get("alocado", False),
                        "broker_mediador":     info_token.get("broker_mediador", "---"),
                        "cliente_atendido":    info_token.get("cliente_atendido"),
                        "urgencia_original":   info_token.get("urgencia_original"),
                        "originador_original": info_token.get("originador_original"),
                        "carteira_original":   info_token.get("carteira_original", ""),
                        "tx_assinada_original": info_token.get("tx_assinada_original", "")
                    })

            self.filas_token[self.broker_id] = list(self.queue)

            self.log.info("<<< [SAÍDA] Estado do Token pronto para envio:")
            self._print_drones_status()

        outbound = {
            "drones": dict(self.drones_token), 
            "filas":  dict(self.filas_token), 
            "ts":     self._tick(), 
            "de":     self.broker_id
        }

        # Encaminhamento confiável via TCP
        while True:
            with self._lock:
                self._rebuild_ring()
                nxt = self.next

            if not nxt:
                self.log.warning("Sozinho no anel... aguardando vizinhos.")
                time.sleep(2.0)
                continue

            self.log.info(f"Tentando enviar token para {nxt['id']}...")
            if self._send_token(nxt, outbound):
                break

            self.log.error(f"Nó {nxt['id']} inalcançável. Forçando rebuild...")
            with self._lock:
                if nxt["id"] in self.known:
                    del self.known[nxt["id"]]
            time.sleep(TOKEN_SEND_RETRY)

    def _send_token(self, nxt: dict, token: dict) -> bool:
        """Abre conexão temporária TCP para despachar o payload do token."""
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(2.0)
            s.connect((nxt["host"], nxt["token_port"]))
            s.sendall(json.dumps(token).encode() + TOKEN_DELIM)
            s.close()
            self.log.info(f"Token -> {nxt['id']} (sucesso)")
            return True
        except Exception as e:
            self.log.warning(f"Falha TCP ao enviar para {nxt['id']}: {e}")
            return False

    # ── Algoritmo de Alocação Pura por Urgência ────────────────────────────────

    def _try_allocate(self):
        """Une as listas, ordena por criticidade absoluta e despacha os drones disponíveis."""
        with self._lock:
            global_requests = []
            for b_id, q_list in self.filas_token.items():
                for req in q_list:
                    if "originador" not in req:
                        req["originador"] = b_id
                    global_requests.append(req)

            if not global_requests:
                return

            # Critério: 1º Maior Urgência (Menor número), 2º Menor Clock Lamport (Desempate)
            global_requests.sort(key=lambda x: (x.get("urgencia", 5), x.get("clock", 0)))

            atendidas = []

            for req in global_requests:
                # Busca o primeiro drone livre no dicionário global do token
                drone_id = next(
                    (did for did, dinfo in self.drones_token.items() if not dinfo.get("alocado")),
                    None,
                )
                
                if drone_id:
                    # Delegação: O nó atual assume mediação e responsabilidade pelo drone e missão
                    self.drones_token[drone_id].update({
                        "alocado":             True,
                        "broker_mediador":     self.broker_id,
                        "cliente_atendido":     req["cliente_id"],
                        "urgencia_original":   req.get("urgencia", 5),
                        "originador_original": req["originador"],
                        # Preservados para recolocar a req na fila caso o drone caia
                        "carteira_original":   req.get("carteira", ""),
                        "tx_assinada_original": req.get("tx_assinada", ""),
                    })

                    self.meus_drones_alocados.add(drone_id)
                    # Guarda os dados da missão localmente, para
                    # que o laudo possa ser emitido depois sem depender de
                    # estarmos com o token em mãos naquele momento.
                    self.missoes_mediadas[drone_id] = {
                        "cliente_atendido":     req["cliente_id"],
                        "urgencia_original":    req.get("urgencia", 5),
                        "originador_original":  req["originador"],
                        "carteira_original":    req.get("carteira", ""),
                        "tx_assinada_original": req.get("tx_assinada", ""),
                    }
                    self._cmd_drone(drone_id, req) # Dispara comando físico imediato
                    
                    self.log.info(
                        f"🚁 ALOCADO (com TOKEN em posse) | broker={self.broker_id} "
                        f"despachou Drone {drone_id} para Cliente {req['cliente_id']} "
                        f"(carteira={ (req.get('carteira') or '—')[:12] }...) "
                        f"| originador_original={req['originador']}"
                    )

                    atendidas.append(req)
                else:
                    break # Sem drones disponíveis; interrompe alocações nesta rodada

            # Remove do token e das filas locais as requisições resolvidas
            for req in atendidas:
                orig = req["originador"]
                if orig in self.filas_token and req in self.filas_token[orig]:
                    self.filas_token[orig].remove(req)
                if orig == self.broker_id:
                    self.queue = [r for r in self.queue if not (r["cliente_id"] == req["cliente_id"] and r["clock"] == req["clock"])]

    # ── Emissão de Laudo — responsabilidade exclusiva do broker mediador ────

    def _emitir_laudo_se_responsavel(self, drone_id: str):
        """
        Ponto de emissão do laudo de missão concluída.

        Chamado diretamente por drone_updates() assim que a telemetria UDP
        do próprio drone confirma "alocado: False"
        """
        with self._lock:
            if drone_id not in self.meus_drones_alocados:
                return  # Não somos o mediador deste drone

            dados = self.missoes_mediadas.get(drone_id)
            self.meus_drones_alocados.discard(drone_id)
            self.missoes_mediadas.pop(drone_id, None)

        if not dados:
            self.log.warning(
                f"Drone {drone_id} estava sob minha mediação, mas os dados "
                f"da missão não foram encontrados — laudo NÃO emitido."
            )
            return

        if not (self.ledger and self.ledger.esta_conectado()):
            self.log.warning(
                f"Ledger indisponível — missão do Drone {drone_id} concluída, "
                f"mas o laudo não pôde ser registrado on-chain."
            )
            return
        
        # Dados a serem registrados no laudo

        dados_laudo = {
            "drone":           drone_id,
            "cliente":         dados.get("cliente_atendido"),
            "broker":          self.broker_id,
            "broker_carteira": BROKER_CARTEIRA,
            "ocorrencia":      "Missão finalizada com sucesso",
            "urgencia":        dados.get("urgencia_original", 5),
            "carteira":        dados.get("carteira_original", ""),
            "ts_conclusao":    time.time(),
        }
        # Dispara a gravação assíncrona
        threading.Thread(
            target=self.ledger.registrar_laudo,
            args=(dados_laudo,),
            daemon=True,
        ).start()
        self.log.info(
            f"✅ MISSÃO CONCLUÍDA: Drone {drone_id} confirmou-se LIVRE via "
            f"telemetria UDP direta — broker {self.broker_id}"
            f"emitindo laudo"
        )

    # ── Painel Unificado de Logs e Status ────────────────────────────────────

    def _print_drones_status(self):
        """Renderiza o painel visual unificado mostrando recursos e filas ordenadas."""
        with self._lock:
            # Painel de Drones
            if not self.drones_token and not self.drones_local:
                self.log.info("=== [RECURSOS] Nenhum drone no sistema ===")
            else:
                self.log.info("=== TABELA DE RECURSOS COMPARTILHADOS (DRONES) ===")
                self.log.info(f"{'ID Drone':<15} | {'Token':<10} | {'Local UDP':<10} | {'Mediador':<15}")
                self.log.info("-" * 60)
                todos = set(self.drones_token) | set(self.drones_local)
                for did in sorted(todos):
                    t_info = self.drones_token.get(did, {})
                    l_info = self.drones_local.get(did, {})
                    if not isinstance(t_info, dict): t_info = {}
                    if not isinstance(l_info, dict): l_info = {}
                    t_status = "EM USO" if t_info.get("alocado") else ("LIVRE" if t_info else "—")
                    l_status = "EM USO" if l_info.get("alocado") else ("LIVRE" if l_info else "—")
                    mediador = t_info.get("broker_mediador") or "---"
                    self.log.info(
                        f"{str(did):<15} | {str(t_status):<10} | "
                        f"{str(l_status):<10} | {str(mediador):<15}"
                    )
            
            # Painel da Fila Global
            self.log.info("=== VISÃO GLOBAL DA FILA DE REQUISIÇÕES (ORDENADA) ===")
            global_requests = []
            for b_id, q_list in self.filas_token.items():
                for req in q_list:
                    r_copy = dict(req)
                    if "originador" not in r_copy:
                        r_copy["originador"] = b_id
                    global_requests.append(r_copy)

            if not global_requests:
                self.log.info("--- Nenhuma requisição aguardando no sistema global ---")
            else:
                self.log.info(f"{'Posição':<7} | {'Cliente ID':<12} | {'Urgência':<8} | {'Clock':<6} | {'Broker Origem':<15}")
                self.log.info("-" * 60)
                
                global_requests.sort(key=lambda x: (x.get("urgencia", 5), x.get("clock", 0)))
                
                for idx, req in enumerate(global_requests, start=1):
                    self.log.info(
                        f"{idx:<7} | {str(req['cliente_id']):<12} | "
                        f"{str(req.get('urgencia', 5)):<8} | "
                        f"{str(req.get('clock', 0)):<6} | "
                        f"{str(req.get('originador', '???')):<15}"
                    )
            
            total_global = len(global_requests)
            self.log.info(f"Resumo: [Local: {len(self.queue)} pendências] | [Global no Anel: {total_global} pendências]")
            self.log.info("==================================================")

    # ── Envio de Comando para Hardware Físico ─────────────────────────────────

    def _cmd_drone(self, drone_id, req):
        """Estabelece link TCP com o rádio do drone para injetar as coordenadas da missão."""
        drone_info = self.drones_local.get(drone_id) or self.drones_token.get(drone_id)
        if not drone_info:
            return
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(2.0)
            s.connect((drone_info.get("host"), drone_info.get("porta")))
            s.sendall((json.dumps({
                "cmd":    "MISSAO",
                "broker": self.broker_id,
                "cliente": req["cliente_id"],
            }) + "\n").encode())
            s.close()
            self.log.info(f"Comando de missão enviado para {drone_id}")
        except Exception as e:
            self.log.error(f"Falha ao enviar comando para drone {drone_id}: {e}")
            # Desfaz a posse contratual caso a conexão física falhe de imediato
            with self._lock:
                if drone_id in self.drones_token:
                    self.drones_token[drone_id].update({"alocado": False, "broker_mediador": "---"})
                self.meus_drones_alocados.discard(drone_id)
                self.missoes_mediadas.pop(drone_id, None)
                
                orig = req.get("originador", self.broker_id)
                if orig == self.broker_id:
                    self.queue.append(req)
                else:
                    if orig in self.filas_token:
                        self.filas_token[orig].append(req)

    # ── Ponto de Entrada do Broker ────────────────────────────────────────────

    def run(self):
        """Orquestra e inicializa todas as threads operacionais as síncronas de suporte."""
        targets = [
            self.token_server,
            self.broker_announce,
            self.broker_listener,
            self.heartbeat_recv,
            self.heartbeat_send,
            self.drone_updates,
            self.drone_reaper,
            self.requests,
        ]
        for target in targets:
            threading.Thread(target=target, daemon=True).start()
        self.token_loop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--id",    required=True)
    parser.add_argument("--tport", type=int, required=True)
    parser.add_argument("--rport", type=int, required=True)
    args = parser.parse_args()
    Broker(args.id, args.tport, args.rport).run()