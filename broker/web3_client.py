"""
web3_client.py — Wrapper de comunicação com o nó Besu LOCAL deste broker

Responsabilidades:
  - Verificar saldo de carteiras (créditos operacionais)
  - Repassar (relay) transações de débito já assinadas pelos clientes
  - Registrar laudos de missão como dados imutáveis em transação assinada
    por este broker
"""

import json
import logging
import os
import socket
import threading
import time

from web3 import Web3

# ── Configuração ──────────────────────────────────────────────────────────────

# Cada broker aponta para o SEU PRÓPRIO nó Besu (validador independente).
LEDGER_URL       = os.getenv("LEDGER_URL", "http://127.0.0.1:8545")
CUSTO_MISSAO_WEI = Web3.to_wei(0.01, "ether")  # 0.01 ETH por missão contratada
CHAIN_ID         = int(os.getenv("CHAIN_ID", "1337"))

# Descoberta automática dos OUTROS validadores QBFT 
BESU_PUBKEY_FILE   = os.getenv("BESU_PUBKEY_FILE", "/besu/key.pub")
BESU_P2P_PORT      = int(os.getenv("BESU_P2P_PORT", "30303"))
PEER_ANNOUNCE_PORT = 50010
PEER_ANNOUNCE_INTERVAL = 5.0

# Identidade deste broker na rede (usada para assinar o registro do laudo)
BROKER_CARTEIRA  = os.getenv("BROKER_CARTEIRA", "")
BROKER_PRIVKEY   = os.getenv("BROKER_PRIVKEY", "")

log = logging.getLogger("web3_client")


def _descobrir_ip_local() -> str:
    """
    Descobre o IP real desta máquina na LAN automaticamente
    """
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]
    except Exception:
        return "127.0.0.1"
    finally:
        s.close()


class Web3Client:
    """
    Cliente Web3 que encapsula toda a lógica de comunicação com o validador
    Besu local. O broker.py importa esta classe e chama seus métodos.
    """

    def __init__(self):
        """Inicializa provedores, travas de concorrência e o estado inicial do cliente."""
        self.w3 = Web3(Web3.HTTPProvider(LEDGER_URL))
        self._conectado = False
        self._laudo_lock = threading.Lock() 
        self.peers_conectados = set()
        self.broker_address = (
            Web3.to_checksum_address(BROKER_CARTEIRA) if BROKER_CARTEIRA else None
        )

        self._inicializar()

    def _inicializar(self):
        """Tenta conectar ao nó Besu local com retentativas."""
        for tentativa in range(1, 11):
            try:
                if self.w3.is_connected():
                    self._conectado = True
                    chain_id = self.w3.eth.chain_id
                    bloco    = self.w3.eth.block_number
                    validadores = []
                    try:
                        validadores = self.w3.manager.request_blocking(
                            "qbft_getValidatorsByBlockNumber", ["latest"]
                        )
                    except Exception:
                        pass
                    log.info(
                        f"Besu conectado em {LEDGER_URL} | chainId={chain_id} "
                        f"| bloco atual={bloco} | validadores QBFT={len(validadores)}"
                    )
                    self._iniciar_descoberta_peers()
                    return
            except Exception as e:
                log.warning(f"Tentativa {tentativa}/10 de conexão com Besu falhou: {e}")
            time.sleep(3)

        log.error(f"Não foi possível conectar ao nó Besu local ({LEDGER_URL}). Operando sem ledger.")

    # ── Descoberta automática dos outros validadores QBFT ───────────────────
    # Usa o mesmo padrão de broadcast UDP que drone.py/client.py
    # já usam para descobrir brokers: cada validador anuncia sua chave
    # pública + o IP real da própria máquina (descoberto sozinho), os
    # outros escutam, e conectam via admin_addPeer — método JSON-RPC
    # nativo do Besu 

    def _iniciar_descoberta_peers(self):
        if not os.path.exists(BESU_PUBKEY_FILE):
            log.warning(
                f"{BESU_PUBKEY_FILE} não encontrado — descoberta automática de "
                "peers Besu desativada (monte o key.pub deste validador)."
            )
            return

        with open(BESU_PUBKEY_FILE) as f:
            pubkey = f.read().strip().removeprefix("0x")

        meu_id   = (self.broker_address or "self")[:10]
        local_ip = _descobrir_ip_local()
        self._peers_besu: dict[str, str] = {}
        self._peers_lock = threading.Lock()

        threading.Thread(
            target=self._escutar_peers_besu, args=(meu_id,), daemon=True,
            name="besu-peer-listener",
        ).start()
        threading.Thread(
            target=self._anunciar_peer_besu, args=(meu_id, pubkey, local_ip), daemon=True,
            name="besu-peer-announce",
        ).start()

        log.info(
            f"Descoberta automática de peers Besu ativa | id={meu_id} "
            f"| ip_local={local_ip} | pubkey={pubkey[:12]}..."
        )

    def _anunciar_peer_besu(self, meu_id: str, pubkey: str, local_ip: str):
        """
        Loop infinito que envia pacotes de broadcast UDP contendo o enode 
        (IP, porta P2P e chave pública) para que os vizinhos possam se conectar.
        """
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        pkt = json.dumps({
            "tipo":     "besu_announce",
            "id":       meu_id,
            "pubkey":   pubkey,
            "host":     local_ip,
            "p2p_port": BESU_P2P_PORT,
        }).encode()
        while True:
            try:
                sock.sendto(pkt, ("255.255.255.255", PEER_ANNOUNCE_PORT))
            except Exception as e:
                log.warning(f"Falha ao anunciar peer Besu: {e}")
            time.sleep(PEER_ANNOUNCE_INTERVAL)

    def _escutar_peers_besu(self, meu_id: str):
        """
        Escuta anúncios na porta UDP parametrizada. Ao receber um novo enode,
        invoca dinamicamente o método de API admin_addPeer no nó Besu local.
        """
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("0.0.0.0", PEER_ANNOUNCE_PORT))
        while True:
            try:
                data, addr = sock.recvfrom(1024)
                pkt = json.loads(data.decode())
                if pkt.get("tipo") != "besu_announce" or pkt.get("id") == meu_id:
                    continue

                enode = f"enode://{pkt['pubkey']}@{pkt['host']}:{pkt['p2p_port']}"
                
                with self._peers_lock:
                    # Correção: Se o ID do peer já existe no nosso controle interno,
                    # significa que já enviamos o comando para o Besu. Ignora o pacote UDP redundante.
                    if pkt["id"] in self._peers_besu:
                        continue
                    self._peers_besu[pkt["id"]] = enode

                try:
                    # Executa a chamada RPC admin_addPeer no nó Besu local
                    resultado = self.w3.manager.request_blocking("admin_addPeer", [enode])
                    
                    if resultado:
                        log.info(f"Peer Besu {pkt['id']} registrado com sucesso no nó local ({addr[0]})")
                    else:
                        log.debug(f"admin_addPeer retornou False para {pkt['id']} (nó já conectado ou em handshake)")
                except Exception as e:
                    # Só exibe erro se o comando JSON-RPC falhar fisicamente
                    log.error(f"Falha na comunicação RPC ao adicionar peer Besu {pkt['id']}: {e}")
            except Exception as e:
                log.error(f"Erro no listener de peers Besu: {e}")

    # ── Lógica de Saldo ──────────────────

    def verificar_saldo(self, endereco: str) -> float:
        """
        Retorna o saldo em Ether de um endereço.
        Pode ser chamado contra QUALQUER um dos 4 nós Besu — o resultado
        deve ser idêntico em todos eles
        """
        if not self._conectado:
            return 0.0
        try:
            saldo_wei = self.w3.eth.get_balance(Web3.to_checksum_address(endereco))
            saldo_eth = Web3.from_wei(saldo_wei, "ether")
            log.debug(f"Saldo de {endereco[:10]}...: {saldo_eth} ETH")
            return float(saldo_eth)
        except Exception as e:
            log.error(f"Erro ao verificar saldo de {endereco}: {e}")
            return 0.0

    def tem_saldo_suficiente(self, endereco: str) -> bool:
        """Verifica se o endereço possui créditos para contratar ao menos uma missão."""
        saldo = self.verificar_saldo(endereco)
        custo_eth = float(Web3.from_wei(CUSTO_MISSAO_WEI, "ether"))
        return saldo >= custo_eth

    # ── API Pública: Escrita ─────────────────────────────────────────────────

    def enviar_transacao_assinada(self, raw_tx_hex: str) -> str | None:
        """
        Atua como retransmissor. Envia transações pré-assinadas de débito 
        recebidas dos clientes. Aguarda o recibo do bloco de forma síncrona por até 30s.
        """
        if not self._conectado:
            log.warning("Besu desconectado — débito não repassado.")
            return None
        try:
            raw = raw_tx_hex[2:] if raw_tx_hex.startswith("0x") else raw_tx_hex
            tx_hash = self.w3.eth.send_raw_transaction(bytes.fromhex(raw))
            recibo = self.w3.eth.wait_for_transaction_receipt(tx_hash, timeout=30)

            if recibo.get("status") != 1:
                log.warning(f"Transação de débito revertida pela rede | tx={tx_hash.hex()[:16]}...")
                return None

            hash_hex = tx_hash.hex()
            log.info(
                f"Débito confirmado pela rede QBFT | bloco={recibo['blockNumber']} "
                f"| tx={hash_hex[:16]}..."
            )
            return hash_hex
        except Exception as e:
            # Cobre nonce já usado (duplo gasto), saldo insuficiente,
            # assinatura inválida, etc. — todos tratados como rejeição.
            log.warning(f"Débito REJEITADO pela rede Besu (duplo gasto/saldo/assinatura?): {e}")
            return None

    def registrar_laudo(self, dados_laudo: dict) -> str | None:
        """
        Serializa os dados do laudo técnico em formato hexadecimal e injeta no campo 'data' 
        de uma transação assinada pela chave do próprio Broker. Usa uma trava de concorrência 
        (Lock) para impedir colisões de Nonce em requisições paralelas simultâneas.
        """
        if not self._conectado:
            log.warning("Besu desconectado — laudo não registrado no ledger.")
            return None
        if not (self.broker_address and BROKER_PRIVKEY):
            log.warning("BROKER_CARTEIRA/BROKER_PRIVKEY ausentes — laudo não registrado.")
            return None
        try:
            laudo_bytes = json.dumps(dados_laudo, ensure_ascii=False).encode("utf-8")
            
            with self._laudo_lock:
                nonce = self.w3.eth.get_transaction_count(self.broker_address, "pending")

                tx = {
                    "from":     self.broker_address,
                    "to":       self.broker_address,  
                    "value":    0,
                    "gas":      300000,
                    "gasPrice": 0,
                    "nonce":    nonce,
                    "chainId":  CHAIN_ID,
                    "data":     "0x" + laudo_bytes.hex(),
                }
                assinada = self.w3.eth.account.sign_transaction(tx, BROKER_PRIVKEY)
                tx_hash  = self.w3.eth.send_raw_transaction(assinada.rawTransaction)

            recibo   = self.w3.eth.wait_for_transaction_receipt(tx_hash, timeout=30)

            hash_hex = tx_hash.hex()
            log.info(
                f"Laudo registrado no ledger (QBFT) | drone={dados_laudo.get('drone')} "
                f"| cliente={dados_laudo.get('cliente')} "
                f"| bloco={recibo['blockNumber']} | tx={hash_hex[:16]}..."
            )
            return hash_hex
        except Exception as e:
            log.error(f"Erro ao registrar laudo: {e}")
            return None

    def esta_conectado(self) -> bool:
        return self._conectado