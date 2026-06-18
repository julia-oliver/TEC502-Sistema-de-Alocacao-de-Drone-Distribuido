import argparse
import json
import logging
import random
import socket
import threading
import time

# ── Constantes do Sistema ─────────────────────────────────────────────────────

BROKER_ANNOUNCE_PORT = 50000 # Porta global para escutar anúncios dos brokers
BROKER_TTL           = 15.0  # Tempo máximo sem anúncio para remover broker da lista

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s  %(message)s",
    datefmt="%H:%M:%S",
)


class Drone:

    def __init__(self, drone_id: str, cmd_port: int):
        self.drone_id = drone_id
        self.cmd_port = cmd_port

        # Lock para proteger o estado interno do drone contra condições de corrida
        self._lock = threading.Lock()

        # Estado Operacional do Drone
        self.alocado   = False
        self.broker    = None
        self.missao    = None
        self.completas = 0

        # Brokers ativos descobertos na rede física
        self.brokers: dict[str, dict] = {}

        self._hostname        = socket.gethostname()
        self._discovery_ready = threading.Event() # Sinaliza quando o primeiro broker surge

        self.log = logging.getLogger(f"drone.{drone_id}")
        self.log.info(f"Iniciado | cmd_port={cmd_port} | hostname={self._hostname}")

    # ── Thread: broker_listener (Descoberta Passiva) ──────────────────────────

    def broker_listener(self):
        """Intercepta os broadcasts UDP dos Brokers para mapear quem está ativo."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("", BROKER_ANNOUNCE_PORT))
        sock.settimeout(BROKER_TTL)

        while True:
            try:
                data, addr = sock.recvfrom(512)
                pkt = json.loads(data.decode())

                if pkt.get("tipo") == "broker_announce":
                    bid   = pkt["id"]
                    host  = addr[0]
                    tport = int(pkt["token_port"])

                    with self._lock:
                        novo = bid not in self.brokers
                        self.brokers[bid] = {
                            "host":           host,
                            "drone_udp_port": tport + 1, 
                            "ts":             time.time(),
                        }

                    # Se for um broker novo na rede, força uma notificação imediata
                    if novo:
                        self.log.info(f"Broker {bid} descoberto em {host}")
                        self._discovery_ready.set()
                        self._notify("drone_update")

            except socket.timeout:
                # Varredura de Brokers Inativos (Remoção por falta de anúncio)
                with self._lock:
                    mortos = [bid for bid, info in self.brokers.items()
                              if time.time() - info.get("ts", 0) > BROKER_TTL]
                    for bid in mortos:
                        self.log.warning(f"Broker {bid} parou de anunciar — removido")
                        del self.brokers[bid]
            except Exception:
                pass

    # ── Envio de Estado (Broadcast Direcionado Unicast) ───────────────────────

    def _notify(self, tipo: str = "drone_update"):
        """Dispara o status atual do drone para todos os brokers conhecidos via UDP."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        with self._lock:
            pkt = json.dumps({
                "tipo":     tipo,
                "drone_id": self.drone_id,
                "porta":    self.cmd_port,
                "alocado":  self.alocado,
                "broker":   self.broker,
                "host":     self._hostname,
            }).encode()
            brokers_snapshot = dict(self.brokers)

        # Envia individualmente para a porta UDP de telemetria de cada Broker
        for info in brokers_snapshot.values():
            try:
                sock.sendto(pkt, (info["host"], info["drone_udp_port"]))
            except Exception:
                pass
        sock.close()

    # ── Thread: register (Manutenção de Presença) ────────────────────────────

    def register(self):
        """Garante o envio periódico de batimentos cardíacos (Heartbeats) para a rede."""
        self.log.info("Aguardando descoberta de ao menos um broker...")
        self._discovery_ready.wait()
        self._notify("drone_update")
        self.log.info("Iniciando heartbeat periódico (30 s)")
        while True:
            self._notify("drone_heartbeat")
            time.sleep(30.0)

    # ── Thread: cmd_server (Recepção de Ordens TCP) ───────────────────────────

    def cmd_server(self):
        """Servidor TCP dedicado a receber ordens de missão vindas dos Brokers."""
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(("0.0.0.0", self.cmd_port))
        srv.listen(5)
        self.log.info(f"Aguardando comandos TCP:{self.cmd_port}")
        while True:
            try:
                conn, _ = srv.accept()
                threading.Thread(target=self._handle_cmd, args=(conn,), daemon=True).start()
            except Exception as e:
                self.log.error(f"CMD server: {e}")

    def _handle_cmd(self, conn: socket.socket):
        """Processa o fluxo contínuo de linhas de comando recebidas na conexão."""
        try:
            f = conn.makefile("r")
            for linha in f:
                linha = linha.strip()
                if not linha:
                    continue
                self._process_cmd(json.loads(linha))
        except Exception:
            pass
        finally:
            conn.close()

    def _process_cmd(self, cmd: dict):
        """Valida e aceita a missão caso o drone não esteja ocupado."""
        if cmd.get("cmd") == "MISSAO":
            with self._lock:
                if self.alocado:
                    return # Ignora o comando se já estiver em voo
                self.alocado = True
                self.broker  = cmd.get("broker")
                self.missao  = cmd
            
            self.log.info("Missão recebida!")
            self._notify("drone_occupied_event") # Alerta imediato de ocupação
            threading.Thread(target=self._executar_missao, daemon=True).start()

    # ── Execução e Finalização da Missão ──────────────────────────────────────

    def _executar_missao(self):
        """Simula o tempo gasto pelo hardware do drone executando a rota no mar."""
        duracao = random.uniform(8.0, 15.0)
        self.log.info(f"Missão iniciada — duração simulada: {duracao:.1f}s")
        inicio = time.time()
        while time.time() - inicio < duracao:
            time.sleep(2.0)
            elapsed = time.time() - inicio
            self.log.info(
                f"Em missão {elapsed:.0f}/{duracao:.0f}s | cliente={self.missao.get('cliente')}"
            )
        self._finalizar_missao()

    def _finalizar_missao(self):
        """Reseta o estado operacional e notifica a rede que o recurso está livre."""
        with self._lock:
            self.alocado   = False
            self.broker    = None
            self.missao    = None
            self.completas += 1
        self.log.info("Missão concluída — disponível")
        self._notify("drone_available_event") # Avisa brokers para atualizar tabelas e token

    # ── Thread: status (Painel de Telemetria Local) ───────────────────────────

    def status(self):
        """Exibe no console periodicamente o panorama de saúde do container."""
        while True:
            time.sleep(5.0)
            with self._lock:
                estado        = f"ALOCADO ({self.broker})" if self.alocado else "DISPONÍVEL"
                completas     = self.completas
                brokers_vivos = list(self.brokers.keys())
            self.log.info(
                f"Estado: {estado} | Missões completas: {completas} | "
                f"Brokers: {brokers_vivos}"
            )

    # ── Ponto de Entrada ──────────────────────────────────────────────────────

    def run(self):
        """Inicializa as threads assíncronas concorrentes de monitoramento e serviço."""
        threads = [
            ("listener", self.broker_listener),
            ("register", self.register),
            ("cmd",      self.cmd_server),
            ("status",   self.status),
        ]
        for name, target in threads:
            threading.Thread(target=target, name=name, daemon=True).start()

        self.log.info("Drone ativo.")
        try:
            while True:
                time.sleep(1)
        except (KeyboardInterrupt, SystemExit):
            self.log.info("Drone encerrado.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Drone autônomo de monitoramento")
    parser.add_argument("--id",    required=True,           help="ID único do drone")
    parser.add_argument("--porta", type=int, required=True, help="Porta TCP para comandos")
    args = parser.parse_args()
    Drone(args.id, args.porta).run()