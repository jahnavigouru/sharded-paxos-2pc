import threading
import time
from xmlrpc.client import ServerProxy


class Heartbeat:
    """Periodically sends heartbeat RPCs from a leader to its acceptors."""

    def __init__(self, leader, interval: float = 1.0):
        self.leader = leader
        self.interval = interval
        self._stop_event = threading.Event()
        self._thread = None

    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop_event.set()

    def _run(self):
        while not self._stop_event.is_set():
            if not self.leader.isNodeActive:
                self._handle_leader_inactive()
                break

            cluster = getattr(self.leader, "cluster", None)
            acceptors = cluster.get_acceptors() if cluster else []

            for acceptor in acceptors:
                try:
                    proxy = ServerProxy(f"http://{acceptor.host}:{acceptor.port}")
                    proxy.receive_heartbeat(self.leader.node_id)
                except Exception:

                    pass

            self._stop_event.wait(self.interval)

    def _handle_leader_inactive(self):
        cluster = getattr(self.leader, "cluster", None)
        if cluster and cluster.leader is self.leader:
            cluster.leader = None
        self.stop()
