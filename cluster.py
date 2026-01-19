from leader import Leader
from acceptor import Acceptor
from node import Node
from log_models import Ballot
from dbconnection import DBConnection
from typing import Optional
import threading
import time
import os

class Cluster:
    def __init__(self):
        self.nodes = []
        self.shard = None
        self.leader = None
        self.acceptors = []
        self.ballot_id = 0
        self.client_cluster_map = None
        self.leader_election_active = False
        self.lock = threading.Lock()
    
    def add_node(self, node):
        self.nodes.append(node)
    
    def remove_node(self, node):
        if node in self.nodes:
            self.nodes.remove(node)
    
    def get_nodes(self):
        return self.nodes
    
    def set_shard(self, shard):
        self.shard = shard
    
    def get_shard(self):
        return self.shard
    
    def set_leader(self, node):
        leader = Leader(
            node_id=node.node_id,
            cluster=self,
            host=node.host,
            port=node.port,
            server=getattr(node, 'server', None),
            running=getattr(node, 'running', False),
            isNodeActive=getattr(node, 'isNodeActive', True),
            logs=getattr(node, 'logs', None)
        )
        leader.register_with_server()

        new_acceptors = []

        active_nodes = [n for n in self.nodes if n.isNodeActive]
        nodes_snapshot = list(active_nodes)
        for n in nodes_snapshot:
            if n.node_id != node.node_id:
                acceptor = Acceptor(
                    node_id=n.node_id,
                    cluster=self,
                    host=n.host,
                    port=n.port,
                    server=getattr(n, 'server', None),
                    running=getattr(n, 'running', False),
                    isNodeActive=getattr(n, 'isNodeActive', True),
                    logs=getattr(n, 'logs', None)
                )
                acceptor.register_with_server()
                new_acceptors.append(acceptor)

        with self.lock:
            self.leader = leader
            self.ballot_id += 1
            self.leader_election_active = False
            self.acceptors = new_acceptors
        


        leader.leader_elected = True
        

        for acceptor in new_acceptors:
            if hasattr(acceptor, '_reset_leader_watchdog'):
                acceptor._reset_leader_watchdog()
        
        self.leader.start_heartbeat()
    
    def get_leader(self):
        return self.leader
    
    def get_acceptors(self):
        return self.acceptors
    
    def quorum_size(self):

        active_nodes = [n for n in self.nodes if n.isNodeActive]
        return (len(active_nodes) + 1) // 2
    
    def get_ballot(self):
        if self.leader:
            return Ballot(ballotID=self.ballot_id, nodeID=self.leader.node_id)
        return None
    
    def init_db_accounts(self, base_dir: str = '2PC_DB'):
        """Initialize accounts for all nodes in the cluster. Creates fresh DBConnection per node."""
        if not self.shard:
            return
        
        import sys
        from dbconnection import DBConnection
        
        os.makedirs(base_dir, exist_ok=True)
        accounts = [(client_id, 10) for client_id in self.shard.get_clients()]
        

        leader = self.get_leader()
        nodes_to_init = []
        if leader:
            nodes_to_init.append(leader)
        nodes_to_init.extend(self.get_acceptors())

        for node_like in nodes_to_init:
            db_path = os.path.join(base_dir, f'2pc_node_{node_like.node_id}.db')
            try:

                if hasattr(node_like, 'db') and node_like.db:
                    try:
                        node_like.db.close()
                    except:
                        pass
                

                node_like.db = DBConnection(db_path)
                

                node_like.db.init_accounts(accounts)
            except Exception as e:
                raise
    
    def set_client_cluster_map(self, client_cluster_map):
        self.client_cluster_map = client_cluster_map

    def trigger_leader_election(self, node: Optional[Node] = None):
        with self.lock:
            if self.leader_election_active:
                return
            
            old_leader = self.leader


            if old_leader and old_leader.leader_elected and old_leader.isNodeActive:
                for acceptor in self.acceptors:
                    if hasattr(acceptor, '_reset_leader_watchdog'):
                        acceptor._reset_leader_watchdog()
                return
            
            self.leader_election_active = True

            active_nodes = [n for n in self.nodes if n.isNodeActive]

            if node and node.isNodeActive:
                candidate = node
            else:
                candidate = active_nodes[0] if active_nodes else None
            nodes_snapshot = list(active_nodes)
        
        if old_leader:
            old_leader.stop_heartbeat()
        
        try:
            new_leader: Optional[Leader] = None
            if candidate and candidate.isNodeActive:
                new_leader = Leader(
                    node_id=candidate.node_id,
                    cluster=self,
                    host=candidate.host,
                    port=candidate.port,
                    server=getattr(candidate, 'server', None),
                    running=getattr(candidate, 'running', False),
                    isNodeActive=getattr(candidate, 'isNodeActive', True),
                    logs=getattr(candidate, 'logs', None)
                )
                new_leader.register_with_server()

                new_leader.start_heartbeat()

                new_acceptors = []

                for n in nodes_snapshot:
                    if n.node_id == candidate.node_id:
                        continue
                    if not n.isNodeActive:
                        continue
                    acceptor = Acceptor(
                        node_id=n.node_id,
                        cluster=self,
                        host=n.host,
                        port=n.port,
                        server=getattr(n, 'server', None),
                        running=getattr(n, 'running', False),
                        isNodeActive=getattr(n, 'isNodeActive', True),
                        logs=getattr(n, 'logs', None)
                    )
                    acceptor.register_with_server()
                    new_acceptors.append(acceptor)

                with self.lock:
                    self.leader = new_leader
                    self.ballot_id += 1
                    self.acceptors = new_acceptors
                
                try:
                    new_leader.leader_election()


                    new_leader.leader_elected = True
                    time.sleep(0.2)
                    if not new_leader.leader_election_result():
                        new_leader.stop_heartbeat()
                        with self.lock:

                            self.leader = None
                            self.leader_election_active = False
                    else:
                        for acceptor in new_acceptors:
                            if hasattr(acceptor, '_reset_leader_watchdog'):
                                acceptor._reset_leader_watchdog()
                except Exception as e:
                    pass
        finally:
            with self.lock:
                if self.leader_election_active:
                    self.leader_election_active = False
