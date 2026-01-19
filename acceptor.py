from node import Node
from typing import Optional, Dict, List
from log_models import ClientRequest, Ballot, LogEntry, LogStatus, NewViewAcceptLog, ResponseType, PayloadIntraShard, LogType, PayloadLeaderElection, PayloadLeaderElectionAck
from utils import dict_to_client_request, dict_to_payload, payload_to_dict, dict_to_payload_leader_election, payload_leader_election_ack_to_dict
from xmlrpc.client import ServerProxy
from dbconnection import DBConnection
from concurrent.futures import ThreadPoolExecutor
import threading
import os
import time
import random

class Acceptor(Node):
    def __init__(self, node_id, cluster, host='localhost', port=8000, server=None, running=False, isNodeActive=True, logs: Optional[Dict[int, List[LogEntry]]] = None):
        super().__init__(node_id, host, port)
        self.cluster = cluster
        self.current_ballot = None
        if server is not None:
            self.server = server
        self.running = running
        self.isNodeActive = isNodeActive
        if logs is not None:
            self.logs = logs
        os.makedirs('2PC_DB', exist_ok=True)


        self.db = None
        self.heartbeat_timeout = random.uniform(2.5, 3.0)
        self._last_leader_message = time.time()
        self._heartbeat_stop_event = threading.Event()
        self._heartbeat_update_event = threading.Event()
        self.lock = threading.Lock()
        self.executor = ThreadPoolExecutor(max_workers=32)
        self._heartbeat_monitor_thread = threading.Thread(target=self._monitor_leader_heartbeat, daemon=True)
        self._heartbeat_monitor_thread.start()

    def _ensure_active(self):
        if not self.isNodeActive:
            raise ConnectionResetError("Simulated network drop")

    def _reset_leader_watchdog(self):
        with self.lock:
            self._last_leader_message = time.time()
        self._heartbeat_update_event.set()

    def _monitor_leader_heartbeat(self):
        while not self._heartbeat_stop_event.is_set():
            now = time.time()
            with self.lock:
                deadline = self._last_leader_message + self.heartbeat_timeout
            wait_time = max(0, deadline - now)

            self._heartbeat_update_event.wait(wait_time)
            if self._heartbeat_stop_event.is_set():
                break

            if self._heartbeat_update_event.is_set():
                self._heartbeat_update_event.clear()
                continue

            self._handle_leader_timeout()

    def _handle_leader_timeout(self):

        if not self.isNodeActive:
            return
        
        cluster = self.cluster

        if not cluster or cluster.leader_election_active:
            with self.lock:
                self._last_leader_message = time.time()
            return

        current_leader = cluster.get_leader() if cluster else None


        if current_leader and current_leader.leader_elected and current_leader.isNodeActive:
            self._reset_leader_watchdog()
            return
        


        if current_leader and hasattr(current_leader, 'cross_shard_timers') and current_leader.cross_shard_timers:
            with self.lock:
                self._last_leader_message = time.time()
            return
        


        if current_leader and hasattr(current_leader, 'intra_shard_timers') and current_leader.intra_shard_timers:
            with self.lock:
                self._last_leader_message = time.time()
            return
        


        if self.db:
            with self.lock:

                try:
                    locked_accounts = self.db.conn.execute('SELECT COUNT(*) FROM "2pc_accounts" WHERE locked = 1').fetchone()
                    if locked_accounts and locked_accounts[0] > 0:
                        self._last_leader_message = time.time()
                        return
                except:
                    pass
        

        if current_leader and current_leader.isNodeActive:
            if hasattr(current_leader, 'heartbeat') and current_leader.heartbeat and current_leader.heartbeat._thread and current_leader.heartbeat._thread.is_alive():
                self._reset_leader_watchdog()
                return

        try:
            cluster.trigger_leader_election(self)
        except Exception as e:
            pass
        finally:
            with self.lock:
                self._last_leader_message = time.time()
    
    def register_with_server(self):
        if hasattr(self, 'server') and self.server:
            self.server.register_instance(self)
            self.server.register_function(self.send_accept_intra_shard, 'send_accept_intra_shard')
            self.server.register_function(self.send_commit_intra_shard, 'send_commit_intra_shard')
            self.server.register_function(self.receive_heartbeat, 'receive_heartbeat')
            self.server.register_function(self.prepare, 'prepare')
    
    def send_accept_intra_shard(self, payload_dict, isParticipantCluster=False):
        self._ensure_active()
        self._reset_leader_watchdog()
        payload = dict_to_payload(payload_dict)
        new_ballot = payload.ballot
        
        ballot_updated = False
        with self.lock:
            if self.current_ballot is None:
                self.current_ballot = new_ballot
                ballot_updated = True
            else:
                if (new_ballot.ballotID > self.current_ballot.ballotID or
                    (new_ballot.ballotID == self.current_ballot.ballotID and new_ballot.nodeID >= self.current_ballot.nodeID)):
                    self.current_ballot = new_ballot
                    ballot_updated = True
        
        if ballot_updated:
            thread = threading.Thread(target=self.send_accepted_to_leader_intra_shard, args=(payload, isParticipantCluster), daemon=True)
            thread.start()
        
        return f"Accept received by acceptor {self.node_id}"
    
    def send_accepted_to_leader_intra_shard(self, payload: PayloadIntraShard, isParticipantCluster=False):
        existing_status = None
        with self.lock:
            if payload.seq in self.logs and self.logs[payload.seq]:
                existing_status = self.logs[payload.seq][0].status

        if payload.reqType is None:
            log_entry = LogEntry(
                type=LogType.IS,
                status=LogStatus.A,
                ballot=payload.ballot,
                seq=payload.seq,
                value=payload.clientReq
            )
        elif payload.reqType is ResponseType.NEWVIEW:
            new_status = LogStatus.E if existing_status == LogStatus.E else LogStatus.A
            log_entry = LogEntry(
                type=LogType.IS,
                status=new_status,
                ballot=payload.ballot,
                seq=payload.seq,
                value=payload.clientReq
            )
        elif payload.reqType is ResponseType.PREPARE:
            log_entry = LogEntry(
                type=LogType.P,
                status=LogStatus.A,
                ballot=payload.ballot,
                seq=payload.seq,
                value=payload.clientReq
            )
        elif payload.reqType is ResponseType.COMMIT:
            log_entry = LogEntry(
                type=LogType.C,
                status=LogStatus.A,
                ballot=payload.ballot,
                seq=payload.seq,
                value=payload.clientReq
            )
        elif payload.reqType is ResponseType.ABORT:
            log_entry = LogEntry(
                type=LogType.AB,
                status=LogStatus.A,
                ballot=payload.ballot,
                seq=payload.seq,
                value=payload.clientReq
            )
        
        with self.lock:
            existing_status = None
            if payload.seq in self.logs and self.logs[payload.seq]:
                existing_status = self.logs[payload.seq][0].status
            if existing_status == LogStatus.E:
                log_entry.status = LogStatus.E
            if payload.seq not in self.logs:
                self.logs[payload.seq] = [log_entry]
            else:
                if payload.reqType is ResponseType.COMMIT or payload.reqType is ResponseType.ABORT:
                    self.logs[payload.seq].append(log_entry)
                else:
                    self.logs[payload.seq][0] = log_entry
        
        leader = self.cluster.get_leader()
        try:
            leader_proxy = ServerProxy(f'http://{leader.host}:{leader.port}')
            payload_dict = payload_to_dict(payload)
            result = leader_proxy.receive_accepted_intra_shard(payload_dict, self.node_id, isParticipantCluster)
        except Exception as e:
            pass
    
    def send_commit_intra_shard(self, payload_dict):
        self._ensure_active()
        self._reset_leader_watchdog()
        payload: PayloadIntraShard = dict_to_payload(payload_dict)
        new_ballot: Ballot = payload.ballot
        seq = payload.seq
        
        execute_entry = None
        unlock_sender_id = None

        with self.lock:
            ballot_valid = True
            if self.current_ballot is not None:
                ballot_valid = (
                    new_ballot.ballotID > self.current_ballot.ballotID or
                    (new_ballot.ballotID == self.current_ballot.ballotID and new_ballot.nodeID >= self.current_ballot.nodeID)
                )
            if not ballot_valid or seq not in self.logs:
                return f"Commit received by acceptor {self.node_id}"
            
            if payload.reqType is None or payload.reqType is ResponseType.PREPARE or payload.reqType is ResponseType.NEWVIEW:
                if len(self.logs[seq]) == 0:
                    return f"Commit received by acceptor {self.node_id}"
            elif payload.reqType is ResponseType.COMMIT:

                commit_entry = LogEntry(
                    type=LogType.C,
                    status=LogStatus.C,
                    ballot=new_ballot,
                    seq=seq,
                    value=payload.clientReq
                )

                self.logs[seq].append(commit_entry)
                execute_entry = commit_entry
            elif payload.reqType is ResponseType.ABORT:
                if len(self.logs[seq]) < 2:
                    return f"Commit received by acceptor {self.node_id}"
            
            if payload.reqType is None:
                execute_entry = self.logs[seq][0]
                if execute_entry.status != LogStatus.E:
                    execute_entry.status = LogStatus.C
            elif payload.reqType is ResponseType.PREPARE:
                log_entry = self.logs[seq][0]
                if log_entry.status != LogStatus.E:
                    log_entry.status = LogStatus.C
                    execute_entry = log_entry
            elif payload.reqType is ResponseType.NEWVIEW:
                log_entry = self.logs[seq][0]
                if log_entry.status != LogStatus.E:
                    log_entry.status = LogStatus.C
                    execute_entry = log_entry
            elif payload.reqType is ResponseType.COMMIT:

                pass
            elif payload.reqType is ResponseType.ABORT:
                log_entry = self.logs[seq][1]
                if log_entry.status != LogStatus.E:
                    log_entry.status = LogStatus.C
                if self.db and log_entry.value:
                    unlock_sender_id = log_entry.value.sender

        if unlock_sender_id:
            self.db.unlock_account(unlock_sender_id)



        if execute_entry:

            self.execute_log_intra_shard(execute_entry, force_execute=True)
        
        return f"Commit received by acceptor {self.node_id}"
    
    def execute_log_intra_shard(self, log_entry, force_execute=False):
        with self.lock:


            if not force_execute:
                if log_entry.status == LogStatus.E:
                    return
                if log_entry.status != LogStatus.C:
                    return
            
            seq = log_entry.seq
            





            
            if not self.db or not log_entry.value:
                return
            
            client_request = log_entry.value
            sender_id = client_request.sender
            receiver_id = client_request.receiver
            amount = client_request.amount
            

            sender_balance = self.db.get_balance(sender_id)
            receiver_balance = self.db.get_balance(receiver_id)
            
            sender_exists = sender_balance is not None
            receiver_exists = receiver_balance is not None
            

            is_cross_shard = log_entry.type in (LogType.P, LogType.C, LogType.AB)
            

            if is_cross_shard and log_entry.type == LogType.AB:

                if self.db:

                    self.db.rollback_using_wal(seq)
                    self.db.clear_wal(seq)


                    if receiver_exists:

                        if receiver_id is not None:
                            self.db.unlock_account(receiver_id)
                    elif sender_exists:

                        if sender_id is not None:
                            self.db.unlock_account(sender_id)
                    else:

                        if sender_id is not None:
                            self.db.unlock_account(sender_id)
                        if receiver_id is not None:
                            self.db.unlock_account(receiver_id)
                log_entry.status = LogStatus.E
                return
            




            if is_cross_shard and log_entry.type == LogType.P:

                if self.db and sender_id is not None and receiver_id is not None and amount is not None:
                    self.db.append_wal(seq, sender_id, receiver_id, amount, "prepare")
                

                if sender_exists:

                    if sender_balance < amount:

                        if self.db:
                            self.db.unlock_accounts(sender_id, receiver_id)
                            self.db.clear_wal(seq)
                        log_entry.status = LogStatus.E
                        return

                    if self.db:
                        self.db.debit_account(sender_id, amount)

                elif receiver_exists:


                    pass
                else:

                    if self.db:
                        self.db.clear_wal(seq)
                        if sender_id is not None:
                            self.db.unlock_account(sender_id)
                        if receiver_id is not None:
                            self.db.unlock_account(receiver_id)
                    log_entry.status = LogStatus.E
                    return
                
                log_entry.status = LogStatus.E
                return
            

            if is_cross_shard and log_entry.type == LogType.C:




                if receiver_exists:

                    self.db.credit_account(receiver_id, amount)

                    self.db.unlock_account(receiver_id)
                elif sender_exists:


                    if self.db:
                        self.db.clear_wal(seq)
                        if sender_id is not None:
                            self.db.unlock_account(sender_id)
                else:

                    if self.db:
                        self.db.clear_wal(seq)
                        if sender_id is not None:
                            self.db.unlock_account(sender_id)
                        if receiver_id is not None:
                            self.db.unlock_account(receiver_id)
                    log_entry.status = LogStatus.E
                    return
                

                if self.db and receiver_exists:
                    self.db.clear_wal(seq)
                
                log_entry.status = LogStatus.E
                return
            


            if sender_exists and receiver_exists:
                if sender_balance < amount:

                    self.db.unlock_accounts(sender_id, receiver_id)
                    log_entry.status = LogStatus.E
                    return
                self.db.update_balance(sender_id, receiver_id, amount)
                self.db.unlock_accounts(sender_id, receiver_id)
            elif sender_exists and not receiver_exists:
                if sender_balance < amount:

                    self.db.unlock_account(sender_id)
                    log_entry.status = LogStatus.E
                    return
                self.db.debit_account(sender_id, amount)
                self.db.unlock_account(sender_id)
            elif not sender_exists and receiver_exists:
                self.db.credit_account(receiver_id, amount)
                self.db.unlock_account(receiver_id)
            else:

                pass
                log_entry.status = LogStatus.E
                return
            
            log_entry.status = LogStatus.E

    def receive_heartbeat(self, leader_id):
        try:
            self._ensure_active()
        except Exception:
            return f"Acceptor {self.node_id} inactive"
        self._reset_leader_watchdog()
        return f"Heartbeat received by acceptor {self.node_id} from leader {leader_id}"

    def prepare(self, payload_dict):
        self._reset_leader_watchdog()
        send_promise = False
        try:
            payload = dict_to_payload_leader_election(payload_dict)
            with self.lock:
                if self.current_ballot is None:
                    self.current_ballot = payload.ballot
                    send_promise = True
                else:
                    new_ballot = payload.ballot
                    if (
                        new_ballot.ballotID > self.current_ballot.ballotID
                        or (
                            new_ballot.ballotID == self.current_ballot.ballotID
                            and new_ballot.nodeID >= self.current_ballot.nodeID
                        )
                    ):
                        self.current_ballot = new_ballot
                        send_promise = True
            if send_promise:
                self.send_promise_to_proposer()
            return f"Prepare received by acceptor {self.node_id}"
        except Exception:
            return f"Prepare failed at acceptor {self.node_id}"

    def create_new_view_log(self):
        result = []
        with self.lock:
            if not self.logs:
                return result
            for _, entries in self.logs.items():
                for log_entry in entries:
                    new_log = NewViewAcceptLog(
                        ballot=log_entry.ballot,
                        seq=log_entry.seq,
                        value=log_entry.value
                    )
                    result.append(new_log)
        return result

    def send_promise_to_proposer(self):
        try:
            self._ensure_active()
            new_view_logs = self.create_new_view_log()
            with self.lock:
                ballot = self.current_ballot
            ack_payload = PayloadLeaderElectionAck(
                type=ResponseType.ACCEPT,
                ballot=ballot,
                acplogs=new_view_logs,
                acceptorID=self.node_id
            )
            leader = self.cluster.get_leader()
            ack_dict = payload_leader_election_ack_to_dict(ack_payload)
            proxy = ServerProxy(f'http://{leader.host}:{leader.port}')
            proxy.receive_prepare_ack(ack_dict)
        except Exception as e:
            return f"Promise failed from acceptor {self.node_id}: {e}"
        return f"Promise sent from acceptor {self.node_id}"
    
