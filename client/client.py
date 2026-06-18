"""
client.py — Empresa de navegação que contrata drones para escolta de navios.

Responsabilidades:
  - Descobrir brokers via broadcast UDP
  - Enviar requisições de drone ao broker preferido 
  - Informar seu endereço Ethereum (carteira) para débito automático
"""

import argparse
import json
import logging
import random
import socket
import threading
import time

from web3 import Web3

# ── Constantes ────────────────────────────────────────────────────────────────

BROKER_ANNOUNCE_PORT = 50000
BROKER_TTL           = 15.0
REQUEST_TIMEOUT      = 15.0

# Rede Besu QBFT — qualquer um dos 4 validadores responde igual (estado
# replicado por consenso); usado apenas para ler nonce/saldo localmente.
CHAIN_ID         = 1337
CUSTO_MISSAO_WEI = Web3.to_wei(0.01, "ether")  # mesmo valor usado pelos brokers

# Rótulo amigável para os logs ("moedas" = créditos operacionais).
# 1 crédito/moeda == 0.001 ETH  ->  0.01 ETH == 10 moedas (apenas para exibição,
# o valor real movimentado on-chain continua sendo CUSTO_MISSAO_WEI).
MOEDAS_POR_ETH    = 1000
CUSTO_MISSAO_MOEDAS = int(Web3.from_wei(CUSTO_MISSAO_WEI, "ether") * MOEDAS_POR_ETH)

# Intervalo entre requisições automáticas (segundos)
INTERVALO_MIN = 20.0
INTERVALO_MAX = 40.0

# Nomes de navios simulados para tornar os logs mais descritivos
NAVIOS = [
    "MV Atlantic Star", "SS Persian Wind", "MV Gulf Carrier",
    "SS Hormuz Express", "MV Desert Rose", "SS Oil Titan",
]

OCORRENCIAS = [
    ("Escolta de navio suspeito",            2),
    ("Verificação de embarcação à deriva",   1),
    ("Reconhecimento de rota bloqueada",     3),
    ("Monitoramento de tráfego intenso",     5),
    ("Inspeção de objeto flutuante",         4),
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s  %(message)s",
    datefmt="%H:%M:%S",
)


class Client:

    def __init__(self, client_id: str, carteira: str, privkey: str,
                 broker_carteira: str, ledger_url: str, broker_pref: str | None,
                 manual: bool = False):
        """Inicializa as credenciais da empresa, estados de failover e conexão Web3."""
        self.client_id   = client_id
        self.carteira    = Web3.to_checksum_address(carteira)       # Endereço Ethereum desta empresa
        self.privkey     = privkey        # Chave privada desta empresa (assina o débito)
        self.broker_carteira = Web3.to_checksum_address(broker_carteira)  # Carteira do broker-lar
        self.broker_pref = broker_pref   # Broker preferido (pode ser None = qualquer um)
        self.manual      = manual        # Se True, requisições são disparadas via terminal

        # Conexão de leitura com a rede Besu QBFT (qualquer validador serve)
        self.w3 = Web3(Web3.HTTPProvider(ledger_url))

        self._lock = threading.Lock()

        # Brokers ativos descobertos na rede
        self.alive: dict[str, dict] = {}

        self.ativo    = None
        self.failover = False

        # Estatísticas internas do cliente
        self.enviados    = 0
        self.aceitos     = 0
        self.rejeitados  = 0 
        self.clock       = 0

        # Evento para segurar o envio até achar pelo menos um Broker na rede
        self._discovery_ready = threading.Event()

        self.log = logging.getLogger(f"client.{client_id}")
        self.log.info(
            f"Iniciado | modo={'MANUAL' if manual else 'automático'} | "
            f"carteira={carteira[:12]}... | broker_pref={broker_pref or 'qualquer'} "
            f"| paga para broker_carteira={broker_carteira[:12]}..."
        )

    # ── Relógio de Lamport ────────────────────────────────────────────────────

    def _tick(self) -> int:
        """Incrementa o relógio lógico de Lamport para marcar a ordem dos eventos."""
        with self._lock:
            self.clock += 1
            return self.clock

    # ── Thread: broker_listener ───────────────────────────────────────────────

    def broker_listener(self):
        """Escuta broadcasts UDP dos brokers para montar o mapa de nós ativos e gerenciar failback."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("0.0.0.0", BROKER_ANNOUNCE_PORT))
        sock.settimeout(BROKER_TTL)

        while True:
            try:
                data, addr = sock.recvfrom(512)
                pkt = json.loads(data.decode())

                if pkt.get("tipo") == "broker_announce":
                    bid   = pkt["id"]
                    host  = addr[0]
                    rport = int(pkt["req_port"])

                    with self._lock:
                        era_morto = bid not in self.alive
                        self.alive[bid] = {
                            "host":     host,
                            "req_port": rport,
                            "ts":       time.time(),
                        }
                        # Libera os loops de envio, pois já existe um broker ativo
                        self._discovery_ready.set()

                        if era_morto:
                            self.log.info(f"Broker {bid} descoberto em {host}")

                            # Failback: Se o broker preferido voltou, retorna para ele
                            if bid == self.broker_pref and self.failover:
                                self.ativo    = bid
                                self.failover = False
                                self.log.info(f"Failback: retornando ao broker preferido {bid}")

                            if self.ativo is None and (
                                self.broker_pref is None or bid == self.broker_pref
                            ):
                                self.ativo = bid

            except socket.timeout:
                # Limpa do mapa os brokers que não enviam sinais há mais de 15 segundos
                with self._lock:
                    mortos = [bid for bid, info in self.alive.items()
                              if time.time() - info.get("ts", 0) > BROKER_TTL]
                    for bid in mortos:
                        self.log.warning(f"Broker {bid} sumiu — removido")
                        del self.alive[bid]
                        if self.ativo == bid:
                            self.ativo = None
            except Exception:
                pass

    # ── Seleção de Broker ─────────────────────────────────────────────────────

    def _escolher_broker(self):
        """Retorna o broker preferido se estiver vivo; senão escolhe um aleatório."""
        with self._lock:
            if not self.alive:
                return None, None

            # Prioridade total ao preferido configurado
            if self.broker_pref and self.broker_pref in self.alive:
                self.ativo    = self.broker_pref
                self.failover = False
                return self.broker_pref, self.alive[self.broker_pref]

            # Sorteio de contingência caso o preferido esteja fora do ar
            outros = list(self.alive.items())
            if outros:
                bid, info = random.choice(outros)
                if not self.failover:
                    self.log.warning(f"Failover: usando broker {bid}")
                self.ativo    = bid
                self.failover = True
                return bid, info

            return None, None

    # ── Thread: solicitar ─────────────────────────────────────────────────────

    def solicitar_loop(self):
        """Loop principal do modo automático. Gera pedidos aleatórios em intervalos regulados."""
        self.log.info("Aguardando descoberta de broker...")
        self._discovery_ready.wait()
        self.log.info("Iniciando ciclo de requisições")
        time.sleep(random.uniform(2.0, 5.0))

        while True:
            navio     = random.choice(NAVIOS)
            ocorrencia, urgencia = random.choice(OCORRENCIAS)
            self.log.info(
                f"[{navio}] Necessidade detectada | tipo_requisicao='{ocorrencia}' "
                f"(urgência={urgencia})"
            )
            self._solicitar(navio, ocorrencia, urgencia)

            intervalo = random.uniform(INTERVALO_MIN, INTERVALO_MAX)
            time.sleep(intervalo)

    # ── Thread: console_listener (Modo Manual) ───────────────────────────────

    def console_listener(self):
        """Interface interativa via terminal para disparar requisições sob demanda do operador."""
        self.log.info("Aguardando descoberta de broker...")
        self._discovery_ready.wait()
        self._imprimir_menu()

        while True:
            try:
                linha = input("> ").strip()
            except EOFError:
                time.sleep(1.0)
                continue
            except (KeyboardInterrupt, SystemExit):
                raise

            if not linha:
                continue

            cmd = linha.lower()
            if cmd in ("h", "help", "?", "ajuda"):
                self._imprimir_menu()
            elif cmd in ("s", "status"):
                self._imprimir_status_manual()
            elif cmd in ("b", "brokers"):
                self._imprimir_brokers()
            else:
                self._processar_comando_manual(linha)

    def _imprimir_menu(self):
        """Exibe o menu de opções com os navios e ocorrências disponíveis."""
        print("\n=== Cliente manual ===")
        print("Navios:")
        for i, n in enumerate(NAVIOS, start=1):
            print(f"  {i}) {n}")
        print("Ocorrências:")
        for i, (oc, urg) in enumerate(OCORRENCIAS, start=1):
            print(f"  {i}) {oc}  (urgência padrão={urg})")
        print(
            "\nUso: <navio> <ocorrencia> [urgencia]\n"
            "  ex.: 1 3      -> MV Atlantic Star / Reconhecimento de rota bloqueada\n"
            "  ex.: 1 3 5    -> mesmo, forçando urgência=5\n"
            "Comandos: s/status | b/brokers | h/ajuda | Ctrl+C sair\n"
        )

    def _imprimir_status_manual(self):
        """Mostra o resumo atual das métricas e o broker encarregado no console manual."""
        with self._lock:
            ativo    = self.ativo or "—"
            modo     = "FAILOVER" if self.failover else "normal"
            vivos    = list(self.alive.keys())
            enviados = self.enviados
            aceitos  = self.aceitos
            rejeit   = self.rejeitados
        print(
            f"Broker ativo: {ativo} [{modo}] | "
            f"Reqs: {enviados} enviados / {aceitos} aceitos / {rejeit} rejeitados | "
            f"Brokers vivos: {vivos}\n"
        )

    def _imprimir_brokers(self):
        """Lista detalhadamente os IPs e portas dos brokers ativos monitorados."""
        with self._lock:
            vivos = dict(self.alive)
        if not vivos:
            print("Nenhum broker descoberto ainda.\n")
            return
        for bid, info in vivos.items():
            marca = " (ativo)" if bid == self.ativo else ""
            print(f"  {bid}{marca}: {info['host']}:{info['req_port']}")
        print()

    def _processar_comando_manual(self, linha: str):
        """Valida, decodifica a escolha numérica do terminal e despacha a requisição manual."""
        partes = linha.split()
        if len(partes) < 2:
            print("Entrada inválida — esperado: <navio> <ocorrencia> [urgencia]. Digite 'h' para ajuda.\n")
            return
        try:
            navio_idx = int(partes[0]) - 1
            oc_idx    = int(partes[1]) - 1
            navio = NAVIOS[navio_idx]
            ocorrencia, urgencia = OCORRENCIAS[oc_idx]
            if len(partes) >= 3:
                urgencia = int(partes[2])
        except (ValueError, IndexError):
            print("Entrada inválida — índices fora do intervalo ou não numéricos. Digite 'h' para ajuda.\n")
            return

        self.log.info(
            f"[Manual] [{navio}] Disparando requisição | tipo_requisicao='{ocorrencia}' "
            f"(urgência={urgencia})"
        )
        sucesso = self._solicitar(navio, ocorrencia, urgencia)
        print("✓ Requisição entregue.\n" if sucesso else "✗ Requisição falhou (nenhum broker disponível?).\n")

    def _assinar_debito(self) -> str | None:
        """
        Monta e assina LOCALMENTE a transação bruta (raw tx) de 0.01 ETH usando a chave privada do cliente.
        O broker apenas retransmitirá este payload assinado, preservando a segurança da chave.
        """
        try:
            # Consulta o nonce atual da carteira no nó Besu local
            nonce = self.w3.eth.get_transaction_count(self.carteira, "pending")
            tx = {
                "from":     self.carteira,
                "to":       self.broker_carteira,
                "value":    CUSTO_MISSAO_WEI,
                "gas":      21000,
                "gasPrice": 0,                   
                "nonce":    nonce,
                "chainId":  CHAIN_ID,
            }
            # Assinatura local segura com a chave privada
            assinada = self.w3.eth.account.sign_transaction(tx, self.privkey)
            return "0x" + assinada.raw_transaction.hex().removeprefix("0x")
        except Exception as e:
            self.log.error(f"Falha ao assinar transação de débito: {e}")
            return None

    def _disparar_requisicao(self, ocorrencia: str, urgencia: int) -> bool:
        """Orquestra o processo: seleciona o broker, gera a transação assinada e transmite via TCP."""
        bid, info = self._escolher_broker()
        if not bid:
            self.log.warning("Nenhum broker disponível — requisição descartada")
            return False

        tx_assinada = self._assinar_debito()
        if not tx_assinada:
            self.log.warning("Requisição descartada — falha ao assinar débito")
            return False

        self.log.info(
            f"💸 Enviando {CUSTO_MISSAO_MOEDAS} moedas para {bid} | "
            f"tipo_requisicao='{ocorrencia}' (carteira_destino={self.broker_carteira[:12]}...)"
        )

        # Montagem do pacote de dados da requisição
        pedido = json.dumps({
            "cliente_id":  self.client_id,
            "ocorrencia":  ocorrencia,
            "urgencia":    urgencia,
            "ts":          self._tick(),
            "carteira":    self.carteira,         
            "tx_assinada": tx_assinada,           
            "tipo":        "client_request",
        }).encode()

        flag = "[FAILOVER] " if self.failover else ""
        self.log.info(f"→ {bid} {flag}| carteira={self.carteira[:12]}...")

        # Tenta enviar para o broker selecionado
        sucesso = self._enviar(bid, info, pedido)
        if not sucesso:
            # Se falhar fisicamente, reseta o canal atual e tenta uma segunda opção viva (fallback imediato)
            with self._lock:
                self.ativo = None
            bid2, info2 = self._escolher_broker()
            if bid2 and bid2 != bid:
                self.log.warning(f"Tentando fallback via {bid2}")
                sucesso = self._enviar(bid2, info2, pedido)

        # Atualiza contadores estatísticos internos
        with self._lock:
            self.enviados += 1
            if sucesso:
                self.aceitos += 1
            else:
                self.rejeitados += 1

        return sucesso

    def _solicitar(self, navio: str, ocorrencia: str, urgencia: int) -> bool:
        """Função utilitária para formatar a string de missão injetando o nome do navio."""
        return self._disparar_requisicao(f"[{navio}] {ocorrencia}", urgencia)

    def _enviar(self, bid: str, info: dict, pedido: bytes) -> bool:
        """Abre uma conexão de socket TCP curta para descarregar o JSON da requisição no broker."""
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(REQUEST_TIMEOUT)
            s.connect((info["host"], info["req_port"]))
            s.sendall(pedido)
            s.close()
            self.log.info(f"✓ Requisição entregue ao {bid}")
            return True
        except Exception as e:
            self.log.warning(f"Falha ao enviar para {bid}: {e}")
            return False

    # ── Thread: status ────────────────────────────────────────────────────────

    def status(self):
        """Thread periódica (roda a cada 10s no modo automático) imprimindo o panorama geral da aplicação."""
        while True:
            time.sleep(10.0)
            with self._lock:
                ativo    = self.ativo or "—"
                modo     = "FAILOVER" if self.failover else "normal"
                vivos    = list(self.alive.keys())
                enviados = self.enviados
                aceitos  = self.aceitos
                rejeit   = self.rejeitados
            self.log.info(
                f"Broker: {ativo} [{modo}] | "
                f"Reqs: {enviados} enviados / {aceitos} aceitos / {rejeit} rejeitados | "
                f"Vivos: {vivos} | Carteira: {self.carteira[:14]}..."
            )

    # ── Ponto de Entrada ──────────────────────────────────────────────────────

    def run(self):
        """Dispara as threads necessárias em background baseando-se no modo de execução selecionado."""
        threads = [
            ("listener",  self.broker_listener),
        ]
        
        if self.manual:
            # Configura a thread de console interativo terminal
            threads.append(("console", self.console_listener))
        else:
            # Configura as threads de disparo randômico e relatórios de métricas
            threads.append(("status",    self.status))
            threads.append(("solicitar", self.solicitar_loop))

        # Inicializa o pool de execução das threads do cliente
        for name, target in threads:
            threading.Thread(target=target, name=name, daemon=True).start()

        self.log.info("Cliente ativo.")
        try:
            while True:
                time.sleep(1)
        except (KeyboardInterrupt, SystemExit):
            self.log.info("Cliente encerrado.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Empresa cliente do sistema de drones")
    parser.add_argument("--id",              required=True, help="ID único do cliente")
    parser.add_argument("--carteira",        required=True, help="Endereço Ethereum (carteira)")
    parser.add_argument("--privkey",         required=True, help="Chave privada (assina o débito)")
    parser.add_argument("--broker-carteira", required=True, help="Carteira do broker-lar (destino do crédito)")
    parser.add_argument("--ledger-url",      default="http://127.0.0.1:8545",
                         help="Endpoint RPC de QUALQUER validador Besu (leitura de nonce/saldo)")
    parser.add_argument("--broker",          default=None,  help="ID do broker preferido (opcional)")
    parser.add_argument("--manual",          action="store_true",
                         help="Modo manual: requisições disparadas via terminal em vez do loop automático")
    args = parser.parse_args()
    Client(args.id, args.carteira, args.privkey, args.broker_carteira,
           args.ledger_url, args.broker, args.manual).run()