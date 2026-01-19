from node import Node
from log_models import Ballot, ClientRequest, ClientResponse, NewViewAcceptLog, PayloadIntraShard, PayloadCrossShard, PayloadLeaderElection, Transaction, ResponseType, LogEntry, LogStatus, LogType
from utils import dict_to_client_request, client_request_to_dict, payload_to_dict, dict_to_payload, payload_cross_shard_to_dict, dict_to_payload_cross_shard, get_cluster_for_client, client_response_to_dict, payload_leader_election_to_dict, dict_to_payload_leader_election_ack
from heartbeat import Heartbeat
import time
from xmlrpc.client import ServerProxy, Fault
from concurrent.futures import ThreadPoolExecutor
from dbconnection import DBConnection
from typing import Dict, Set, Tuple, Optional, List
import threading
import os

class Leader(Node):
    def __init__(self, node_id, cluster=None, host='localhost', port=8000, server=None, running=False, isNodeActive=True, logs: Optional[Dict[int, List[LogEntry]]] = None):
        super().__init__(node_id, host, port)
        self.cluster = cluster
        if server is not None:
            self.server = server
        self.running = running
        self.isNodeActive = isNodeActive
        if logs is not None:
            self.logs = logs
        self.accepted_votes: Dict[int, Tuple[Set[int], Set[int], Set[int]]] = {}
        self.cross_shard_timers: Dict[int, threading.Timer] = {}
        self.cross_shard_participant_leaders: Dict[int, 'Leader'] = {}
        self.cross_shard_timeout = 1.0
        self.intra_shard_timers: Dict[int, threading.Timer] = {}
        self.intra_shard_timeout = 3.0
        os.makedirs('2PC_DB', exist_ok=True)


        self.db = None
        self.heartbeat = Heartbeat(self)
        self.seq_counter = 0
        self.executor = ThreadPoolExecutor(max_workers=32)

        self.new_view_logs: Dict[int, NewViewAcceptLog] = {}
        self.list_new_view_accept_logs: List[NewViewAcceptLog] = []
        self.promises_received = set()
        self.lock = threading.Lock()
        self.leader_elected = False
        self.new_view_broadcasted = set()

    def _ensure_active(self):
        if not self.isNodeActive:
            raise ConnectionResetError("Simulated network drop")
    
    def register_with_server(self):
        if hasattr(self, 'server') and self.server:
            self.server.register_instance(self)
            self.server.register_function(self.handle_intra_shard_client_request, 'handle_intra_shard_client_request')
            self.server.register_function(self.handle_cross_shard_client_request, 'handle_cross_shard_client_request')
            self.server.register_function(self.receive_accepted_intra_shard, 'receive_accepted_intra_shard')
            self.server.register_function(self.receive_participant_cross_shard_prepare, 'receive_participant_cross_shard_prepare')
            self.server.register_function(self.receive_participant_cross_shard_prepared, 'receive_participant_cross_shard_prepared')
            self.server.register_function(self.receive_participant_cross_shard_comitted, 'receive_participant_cross_shard_comitted')
            self.server.register_function(self.receive_participant_cross_shard_abort, 'receive_participant_cross_shard_abort')
            self.server.register_function(self.receive_coordinator_cross_shard_abort, 'receive_coordinator_cross_shard_abort')

    def start_heartbeat(self):
        if self.heartbeat:
            self.heartbeat.start()

    def stop_heartbeat(self):
        if self.heartbeat:
            self.heartbeat.stop()
    



    
    def handle_intra_shard_client_request(self, request_dict, read_only=False):
        self._ensure_active()
        client_request = dict_to_client_request(request_dict)
        



        sender_balance = self.db.get_balance(client_request.sender) if self.db else None
        
        if not self.leader_elected or (self.cluster and self.cluster.leader_election_active):
            response = ClientResponse(
                type=ResponseType.FAILURE,
                timestamp=time.time(),
                clientID=client_request.clientID,
                balance=int(sender_balance) if sender_balance is not None else 0,
                read_only=read_only,
                node_id=self.node_id
            )
            return client_response_to_dict(response)
        
        if read_only:
            response = ClientResponse(
                type=ResponseType.SUCCESS,
                timestamp=time.time(),
                clientID=client_request.clientID,
                balance=int(sender_balance) if sender_balance is not None else 0,
                read_only=True,
                node_id=self.node_id
            )
            return client_response_to_dict(response)
        
        sender_unlocked = self.db.is_account_unlocked(client_request.sender)
        receiver_unlocked = self.db.is_account_unlocked(client_request.receiver) if client_request.receiver else True
        accounts_unlocked = sender_unlocked and receiver_unlocked
        

        if accounts_unlocked and sender_balance is not None and sender_balance >= client_request.amount:
            with self.lock:
                self.seq_counter += 1
                seq = self.seq_counter
            self.db.lock_accounts(client_request.sender, client_request.receiver)
            self.broadcast_accept_intra_shard(client_request, isParticipantCluster=False, seq=seq)
            self._start_intra_shard_timer(seq, client_request)
        else:
            response = ClientResponse(
                type=ResponseType.FAILURE,
                timestamp=time.time(),
                clientID=client_request.clientID,
                balance=int(sender_balance) if sender_balance is not None else 0,
                node_id=self.node_id
            )
            return client_response_to_dict(response)
    
    def broadcast_accept_intra_shard(self, client_request, cross_shard_req_type=None, isParticipantCluster=False, seq=None, new_view_log=None):
        acceptors = self.cluster.get_acceptors()
        ballot = self.cluster.get_ballot()
        
        if new_view_log:
            default_ballot = ballot
            ballot = new_view_log.ballot or ballot
            if seq is None:
                seq = new_view_log.seq
            if client_request is None:
                client_request = new_view_log.value
            existing_status = None
            with self.lock:
                if seq in self.logs and self.logs[seq]:
                    existing_status = self.logs[seq][0].status
            if existing_status == LogStatus.E:
                new_status = LogStatus.E
            else:
                new_status = LogStatus.A
            
            log_entry = LogEntry(
                type=LogType.IS,
                status=new_status,
                ballot=ballot,
                seq=seq,
                value=client_request
            )
            payload = PayloadIntraShard(
                type=ResponseType.ACCEPT,
                ballot=ballot,
                seq=seq,
                reqType=ResponseType.NEWVIEW,
                clientReq=client_request
            )
        else:
            if seq is None:
                with self.lock:
                    self.seq_counter += 1
                    seq = self.seq_counter
            
            if cross_shard_req_type is None:
                log_entry = LogEntry(
                    type=LogType.IS,
                    status=LogStatus.A,
                    ballot=ballot,
                    seq=seq,
                    value=client_request
                )

                payload = PayloadIntraShard(
                    type=ResponseType.ACCEPT,
                    ballot=ballot,
                    seq=seq,
                    reqType=None,
                    clientReq=client_request
                )
            elif cross_shard_req_type == ResponseType.PREPARE:
                log_entry = LogEntry(
                    type=LogType.P,
                    status=LogStatus.A,
                    ballot=ballot,
                    seq=seq,
                    value=client_request
                )

                payload = PayloadIntraShard(
                    type=ResponseType.ACCEPT,
                    ballot=ballot,
                    seq=seq,
                    reqType=ResponseType.PREPARE,
                    clientReq=client_request
                )
            elif cross_shard_req_type == ResponseType.COMMIT:
                log_entry = LogEntry(
                    type=LogType.C,
                    status=LogStatus.A,
                    ballot=ballot,
                    seq=seq,
                    value=client_request
                )

                payload = PayloadIntraShard(
                    type=ResponseType.ACCEPT,
                    ballot=ballot,
                    seq=seq,
                    reqType=ResponseType.COMMIT,
                    clientReq=client_request
                )
            elif cross_shard_req_type == ResponseType.ABORT:
                log_entry = LogEntry(
                    type=LogType.AB,
                    status=LogStatus.A,
                    ballot=ballot,
                    seq=seq,
                    value=client_request
                )

                payload = PayloadIntraShard(
                    type=ResponseType.ACCEPT,
                    ballot=ballot,
                    seq=seq,
                    reqType=ResponseType.ABORT,
                    clientReq=client_request
                )

        with self.lock:
            if seq not in self.logs:
                self.logs[seq] = [log_entry]
            else:
                if payload.reqType is ResponseType.COMMIT or payload.reqType is ResponseType.ABORT:
                    self.logs[seq].append(log_entry)
                else:
                    self.logs[seq][0] = log_entry
            
            if payload.reqType is None or payload.reqType is ResponseType.PREPARE or payload.reqType is ResponseType.NEWVIEW:
                self.accepted_votes[seq] = ({self.node_id}, set(), set())
            elif payload.reqType is ResponseType.COMMIT:
                if seq in self.accepted_votes:
                    self.accepted_votes[seq][1].add(self.node_id)
            elif payload.reqType is ResponseType.ABORT:
                if isParticipantCluster and seq not in self.accepted_votes:
                    self.accepted_votes[seq] = (set(), set(), {self.node_id})
                elif seq in self.accepted_votes:
                    self.accepted_votes[seq][2].add(self.node_id)
        
        payload_dict = payload_to_dict(payload)
        is_newview = payload.reqType is ResponseType.NEWVIEW

        def send_accept_to_acceptor(acceptor, payload_dict, is_cross_shard, isParticipantCluster):
            try:
                acceptor_proxy = ServerProxy(f'http://{acceptor.host}:{acceptor.port}')
                result = acceptor_proxy.send_accept_intra_shard(payload_dict, isParticipantCluster)
                return result
            except Fault as e:
                return None
            except Exception as e:
                return None
        
        is_cross_shard = cross_shard_req_type is not None
        
        futures = [self.executor.submit(send_accept_to_acceptor, acceptor, payload_dict, is_cross_shard, isParticipantCluster) for acceptor in acceptors]
        for future in futures:
            try:
                future.result()
            except Exception as e:
                pass
    
    def receive_accepted_intra_shard(self, payload_dict, acceptor_node_id, isParticipantCluster=False):
        self._ensure_active()
        payload: PayloadIntraShard = dict_to_payload(payload_dict)
        seq: int = payload.seq

        with self.lock:
            if seq not in self.accepted_votes:
                if payload.reqType is ResponseType.NEWVIEW:
                    self.accepted_votes[seq] = (set(), set(), set())
                else:
                    return f"Unknown seq {seq}"

            accepted_count = 0
            quorum_size = self.cluster.quorum_size()
            should_broadcast_commit = False

            if payload.reqType is None or payload.reqType is ResponseType.PREPARE or payload.reqType is ResponseType.NEWVIEW:
                self.accepted_votes[seq][0].add(acceptor_node_id)
                accepted_count = len(self.accepted_votes[seq][0])
                if payload.reqType is ResponseType.NEWVIEW:
                    already_broadcasted = seq in self.new_view_broadcasted
                    should_broadcast_commit = accepted_count >= quorum_size and not already_broadcasted
                    if should_broadcast_commit:
                        self.new_view_broadcasted.add(seq)
                else:
                    log_entries = self.logs.get(seq, [])
                    already_committed = bool(log_entries and log_entries[0].status in (LogStatus.C, LogStatus.E))
                    should_broadcast_commit = accepted_count >= quorum_size and not already_committed
            elif payload.reqType is ResponseType.COMMIT:
                self.accepted_votes[seq][1].add(acceptor_node_id)
                accepted_count = len(self.accepted_votes[seq][1])
                log_entries = self.logs.get(seq, [])
                already_committed = bool(log_entries and len(log_entries) > 1 and log_entries[1].status in (LogStatus.C, LogStatus.E))
                should_broadcast_commit = accepted_count >= quorum_size and not already_committed
            elif payload.reqType is ResponseType.ABORT:
                self.accepted_votes[seq][2].add(acceptor_node_id)
                accepted_count = len(self.accepted_votes[seq][2])
                log_entries = self.logs.get(seq, [])
                if isParticipantCluster:
                    already_committed = bool(log_entries and len(log_entries) >= 1 and log_entries[0].status in (LogStatus.C, LogStatus.E))
                else:
                    already_committed = bool(log_entries and len(log_entries) > 1 and log_entries[1].status in (LogStatus.C, LogStatus.E))
                should_broadcast_commit = accepted_count >= quorum_size and not already_committed

        if should_broadcast_commit:
            self.broadcast_commit_intra_shard(seq, payload, isParticipantCluster)

        return f"Accepted received by leader {self.node_id}"
    
    def broadcast_commit_intra_shard(self, seq, payload: PayloadIntraShard, isParticipantCluster=False):
        client_request = payload.clientReq
        execute_entry = None
        unlock_sender_id = None
        send_coordinator_prepared = False
        send_participant_commit = False
        send_coordinator_abort = False
        send_failure_response = False
        stop_intra_timer = payload.reqType is None

        with self.lock:
            if seq not in self.logs:
                return
            
            if payload.reqType is None or payload.reqType is ResponseType.PREPARE or payload.reqType is ResponseType.NEWVIEW:
                if len(self.logs[seq]) == 0:
                    return
            elif payload.reqType is ResponseType.ABORT:
                if not isParticipantCluster and len(self.logs[seq]) < 2:
                    return
                if isParticipantCluster and len(self.logs[seq]) == 0:
                    return
            
            if payload.reqType is None:
                execute_entry = self.logs[seq][0]
                execute_entry.status = LogStatus.C
            elif payload.reqType is ResponseType.PREPARE or payload.reqType is ResponseType.NEWVIEW:
                log_entry = self.logs[seq][0]
                if log_entry.status != LogStatus.E:
                    log_entry.status = LogStatus.C

                    execute_entry = log_entry
                if isParticipantCluster and payload.reqType is ResponseType.PREPARE:
                    send_coordinator_prepared = True
            elif payload.reqType is ResponseType.COMMIT:
                commit_entry = LogEntry(
                    type=LogType.C,
                    status=LogStatus.C,
                    ballot=payload.ballot,
                    seq=seq,
                    value=client_request
                )
                self.logs[seq].append(commit_entry)
                execute_entry = commit_entry

                if not isParticipantCluster:
                    send_participant_commit = True
            elif payload.reqType is ResponseType.ABORT:
                if isParticipantCluster and len(self.logs[seq]) == 1:
                    log_entry = self.logs[seq][0]

                    execute_entry = log_entry
                else:
                    log_entry = self.logs[seq][1]
                    if self.db and log_entry.value:
                        unlock_sender_id = log_entry.value.sender

                    execute_entry = log_entry
                log_entry.status = LogStatus.C
                if not isParticipantCluster:
                    send_failure_response = True
                else:
                    send_coordinator_abort = True

        if stop_intra_timer:
            self._stop_intra_shard_timer(seq)

        if unlock_sender_id and self.db:
            self.db.unlock_account(unlock_sender_id)
        
        if execute_entry:
            is_from_new_view = payload.reqType is ResponseType.NEWVIEW
            self.execute_log_intra_shard(execute_entry, isParticipantCluster=isParticipantCluster, is_from_new_view=is_from_new_view)

        if send_failure_response and self.db and client_request:
            sender_balance = self.db.get_balance(client_request.sender)
            response = ClientResponse(
                type=ResponseType.FAILURE,
                timestamp=time.time(),
                clientID=client_request.clientID,
                balance=int(sender_balance) if sender_balance is not None else 0,
                node_id=self.node_id
            )
            self._send_response_to_client(response)

        if send_coordinator_prepared and client_request:
            thread = threading.Thread(target=self.send_coordinator_cross_shard_prepared, args=(client_request, seq), daemon=True)
            thread.start()

        if send_participant_commit and client_request:
            thread = threading.Thread(target=self.send_participat_cross_shard_comitted, args=(client_request, seq), daemon=True)
            thread.start()

        if send_coordinator_abort and client_request:
            thread = threading.Thread(target=self.send_coordinator_cross_shard_abort, args=(client_request, seq), daemon=True)
            thread.start()
        
        acceptors = self.cluster.get_acceptors()
        
        commit_payload = PayloadIntraShard(
            type=ResponseType.COMMIT,
            ballot=payload.ballot,
            seq=seq,
            reqType=payload.reqType,
            clientReq=payload.clientReq
        )
        
        payload_dict = payload_to_dict(commit_payload)
        
        def send_commit_to_acceptor(acceptor, payload_dict):
            try:
                acceptor_proxy = ServerProxy(f'http://{acceptor.host}:{acceptor.port}')
                result = acceptor_proxy.send_commit_intra_shard(payload_dict)
                return result
            except Exception as e:
                return None
        
        if acceptors:
            futures = [self.executor.submit(send_commit_to_acceptor, acceptor, payload_dict) for acceptor in acceptors]
            for future in futures:
                future.result()
    
    def execute_log_intra_shard(self, log_entry, isParticipantCluster=False, is_from_new_view=False):
        response = None
        client_request = None
        sender_id = None
        receiver_id = None
        accounts_locked = False
        
        with self.lock:
            if log_entry.status == LogStatus.E:

                if is_from_new_view and self.db and log_entry.value:
                    client_request = log_entry.value
                    sender_id = client_request.sender
                    receiver_id = client_request.receiver
                    accounts_locked = True
                if accounts_locked:
                    if sender_id is not None and receiver_id is not None:
                        self.db.unlock_accounts(sender_id, receiver_id)
                    elif sender_id is not None:
                        self.db.unlock_account(sender_id)
                return
            if log_entry.status != LogStatus.C:

                if is_from_new_view and self.db and log_entry.value:
                    client_request = log_entry.value
                    sender_id = client_request.sender
                    receiver_id = client_request.receiver
                    accounts_locked = True
                if accounts_locked:
                    if sender_id is not None and receiver_id is not None:
                        self.db.unlock_accounts(sender_id, receiver_id)
                    elif sender_id is not None:
                        self.db.unlock_account(sender_id)
                return
            
            seq = log_entry.seq
            


            is_committed_or_aborted = log_entry.status == LogStatus.C
            


            if not is_committed_or_aborted:
                for prev_seq in range(1, seq):
                    prev_entries = self.logs.get(prev_seq)
                    

                    if not prev_entries:
                        continue
                    
                    for prev_log_entry in prev_entries:
                        if prev_log_entry.type in (LogType.IS, LogType.C):
                            if prev_log_entry.status != LogStatus.E:


                                if is_from_new_view and self.db and log_entry.value:
                                    client_request = log_entry.value
                                    sender_id = client_request.sender
                                    receiver_id = client_request.receiver
                                    accounts_locked = True
                                if accounts_locked:
                                    if sender_id is not None and receiver_id is not None:
                                        self.db.unlock_accounts(sender_id, receiver_id)
                                    elif sender_id is not None:
                                        self.db.unlock_account(sender_id)
                                return
            else:


                for prev_seq in range(1, seq):
                    prev_entries = self.logs.get(prev_seq)
                    if not prev_entries:
                        continue
                    for prev_log_entry in prev_entries:
                        if prev_log_entry.type in (LogType.IS, LogType.C):
                            if prev_log_entry.status != LogStatus.E:
                                break
            
            if not self.db or not log_entry.value:

                if is_from_new_view and self.db and log_entry.value:
                    client_request = log_entry.value
                    sender_id = client_request.sender
                    receiver_id = client_request.receiver
                    accounts_locked = True
                if accounts_locked:
                    if sender_id is not None and receiver_id is not None:
                        self.db.unlock_accounts(sender_id, receiver_id)
                    elif sender_id is not None:
                        self.db.unlock_account(sender_id)
                return
            
            client_request = log_entry.value
            sender_id = client_request.sender
            receiver_id = client_request.receiver
            amount = client_request.amount
            

            is_cross_shard = log_entry.type in (LogType.P, LogType.C, LogType.AB)
            

            if is_cross_shard and log_entry.type == LogType.AB:

                if self.db:

                    self.db.rollback_using_wal(seq)
                    self.db.clear_wal(seq)

                    if isParticipantCluster:

                        if receiver_id is not None:
                            self.db.unlock_account(receiver_id)
                    else:

                        if sender_id is not None:
                            self.db.unlock_account(sender_id)
                log_entry.status = LogStatus.E
                

                if not isParticipantCluster and not is_from_new_view and self.db and client_request:
                    sender_balance = self.db.get_balance(sender_id)
                    if sender_balance is not None:
                        response = ClientResponse(
                            type=ResponseType.FAILURE,
                            timestamp=time.time(),
                            clientID=client_request.clientID,
                            balance=int(sender_balance),
                            node_id=self.node_id
                        )
                        self._send_response_to_client(response)
                
                return
            
            sender_balance = self.db.get_balance(sender_id) if self.db else None
            receiver_balance = self.db.get_balance(receiver_id) if self.db else None
            
            sender_exists = sender_balance is not None
            receiver_exists = receiver_balance is not None
            

            if is_cross_shard and log_entry.type == LogType.P:

                if self.db and sender_id is not None and receiver_id is not None and amount is not None:
                    self.db.append_wal(seq, sender_id, receiver_id, amount, "prepare")
                

                if not isParticipantCluster:

                    if sender_exists:
                        if sender_balance < amount:

                            if self.db:
                                self.db.unlock_accounts(sender_id, receiver_id)
                                self.db.clear_wal(seq)
                            log_entry.status = LogStatus.E
                            return

                        if self.db:
                            self.db.debit_account(sender_id, amount)

                    else:

                        if self.db:
                            self.db.clear_wal(seq)
                            if receiver_id is not None:
                                self.db.unlock_account(receiver_id)
                        log_entry.status = LogStatus.E
                        return
                else:


                    pass
                
                log_entry.status = LogStatus.E
                return
            

            if is_cross_shard and log_entry.type == LogType.C:


                if isParticipantCluster:

                    if receiver_exists:
                        if self.db:
                            self.db.credit_account(receiver_id, amount)

                            self.db.unlock_account(receiver_id)
                    elif sender_exists:

                        if self.db:
                            self.db.clear_wal(seq)
                            self.db.unlock_accounts(sender_id, receiver_id)
                        log_entry.status = LogStatus.E
                        return
                else:


                    if self.db:
                        self.db.clear_wal(seq)
                        if sender_id is not None:
                            self.db.unlock_account(sender_id)
                

                if self.db and isParticipantCluster and receiver_exists:
                    self.db.clear_wal(seq)
                
                log_entry.status = LogStatus.E
                

                if not isParticipantCluster and not is_from_new_view and self.db and client_request:
                    sender_balance = self.db.get_balance(sender_id)
                    if sender_balance is not None:
                        response = ClientResponse(
                            type=ResponseType.SUCCESS,
                            timestamp=time.time(),
                            clientID=client_request.clientID,
                            balance=int(sender_balance),
                            node_id=self.node_id
                        )
                        self._send_response_to_client(response)
                
                return
            

            if sender_exists and receiver_exists:
                if sender_balance < amount:

                    if self.db:
                        self.db.unlock_accounts(sender_id, receiver_id)
                    log_entry.status = LogStatus.E
                    return
                if self.db:
                    self.db.update_balance(sender_id, receiver_id, amount)

                    self.db.unlock_accounts(sender_id, receiver_id)
            elif sender_exists and not receiver_exists:
                if sender_balance < amount:

                    if self.db:
                        self.db.unlock_account(sender_id)
                    log_entry.status = LogStatus.E
                    return
                if self.db:
                    self.db.debit_account(sender_id, amount)

                    self.db.unlock_account(sender_id)
            elif not sender_exists and receiver_exists:
                if self.db:
                    self.db.credit_account(receiver_id, amount)

                    self.db.unlock_account(receiver_id)
            else:

                if is_from_new_view and self.db:
                    if sender_id is not None and receiver_id is not None:
                        self.db.unlock_accounts(sender_id, receiver_id)
                    elif sender_id is not None:
                        self.db.unlock_account(sender_id)
                return
            
            log_entry.status = LogStatus.E
            
            if not isParticipantCluster and not is_from_new_view and self.db and client_request:
                sender_balance = self.db.get_balance(sender_id)
                if sender_balance is not None:
                    response = ClientResponse(
                        type=ResponseType.SUCCESS,
                        timestamp=time.time(),
                        clientID=client_request.clientID,
                        balance=int(sender_balance),
                        node_id=self.node_id
                    )
        if response:
            self._send_response_to_client(response)
    



    
    def handle_cross_shard_client_request(self, request_dict, read_only=False):
        self._ensure_active()
        client_request = dict_to_client_request(request_dict)
        
        sender_id = client_request.sender
        sender_balance = self.db.get_balance(sender_id)
        
        if read_only:
            response = ClientResponse(
                type=ResponseType.SUCCESS,
                timestamp=time.time(),
                clientID=client_request.clientID,
                balance=int(sender_balance) if sender_balance is not None else 0,
                read_only=True,
                node_id=self.node_id
            )
            return client_response_to_dict(response)
        
        sender_unlocked, sender_balance, has_sufficient_balance = self.db.check_sender_unlocked_and_balance(sender_id, client_request.amount)
        
        if sender_unlocked is None or not sender_unlocked or not has_sufficient_balance:
            response = ClientResponse(
                type=ResponseType.FAILURE,
                timestamp=time.time(),
                clientID=client_request.clientID,
                balance=int(sender_balance) if sender_balance is not None else 0,
                node_id=self.node_id
            )
            return client_response_to_dict(response)
        
        with self.lock:
            self.seq_counter += 1
            seq = self.seq_counter
        
        def lock_and_broadcast():
            self.db.lock_account(sender_id)
            self.broadcast_accept_intra_shard(client_request, cross_shard_req_type=ResponseType.PREPARE, isParticipantCluster=False, seq=seq)
        
        thread = threading.Thread(target=lock_and_broadcast, daemon=True)
        thread.start()
        
        if not self.cluster.client_cluster_map or not (receiver_cluster := get_cluster_for_client(client_request.receiver, self.cluster.client_cluster_map)):
            return None
        
        receiver_leader = receiver_cluster.get_leader()
        if receiver_leader:
            self._start_cross_shard_timer(seq, client_request, receiver_leader)
            self.send_participat_cross_shard_prepare(client_request, receiver_leader, isParticipantCluster=True, seq=seq)
    
    def send_participat_cross_shard_prepare(self, client_request, receiver_leader, isParticipantCluster=True, seq=None):
        try:
            transaction = Transaction(
                sender=client_request.sender,
                receiver=client_request.receiver,
                amount=client_request.amount
            )
            
            payload_cross_shard = PayloadCrossShard(
                type=ResponseType.PREPARE,
                t=transaction,
                m=client_request
            )
            
            receiver_leader_proxy = ServerProxy(f'http://{receiver_leader.host}:{receiver_leader.port}')
            payload_dict = payload_cross_shard_to_dict(payload_cross_shard)
            result = receiver_leader_proxy.receive_participant_cross_shard_prepare(payload_dict, isParticipantCluster, seq)
            return result
        except Exception as e:
            return None
    
    def receive_participant_cross_shard_prepare(self, payload_dict, isParticipantCluster=False, seq=None):
        self._ensure_active()
        payload_cross_shard = dict_to_payload_cross_shard(payload_dict)
        client_request = payload_cross_shard.m
        
        receiver_unlocked = self.db.is_account_unlocked(client_request.receiver)
        receiver_balance = self.db.get_balance(client_request.receiver)
        
        if not receiver_unlocked or receiver_balance is None:
            if not receiver_unlocked:
                if seq is None:
                    with self.lock:
                        self.seq_counter += 1
                        seq = self.seq_counter
                self.broadcast_accept_intra_shard(client_request, cross_shard_req_type=ResponseType.ABORT, isParticipantCluster=isParticipantCluster, seq=seq)
                return f"Receiver {client_request.receiver} is locked"
            else:
                return f"Receiver {client_request.receiver} not found"
        

        self.db.lock_account(client_request.receiver)
        
        if seq is None:
            with self.lock:
                seq = max(self.logs.keys()) + 1 if self.logs else 1
        
        self.broadcast_accept_intra_shard(client_request, cross_shard_req_type=ResponseType.PREPARE, isParticipantCluster=isParticipantCluster, seq=seq)
        
        return f"Cross-shard prepare received by leader {self.node_id}"
    
    def send_coordinator_cross_shard_prepared(self, client_request, seq):
        if not self.cluster.client_cluster_map:
            return None
        
        coordinator_cluster = get_cluster_for_client(client_request.sender, self.cluster.client_cluster_map)
        if not coordinator_cluster or not (coordinator_leader := coordinator_cluster.get_leader()):
            return None
        
        try:
            transaction = Transaction(
                sender=client_request.sender,
                receiver=client_request.receiver,
                amount=client_request.amount
            )
            
            payload_cross_shard = PayloadCrossShard(
                type=ResponseType.PREPARED,
                t=transaction,
                m=client_request
            )
            
            coordinator_leader_proxy = ServerProxy(f'http://{coordinator_leader.host}:{coordinator_leader.port}')
            payload_dict = payload_cross_shard_to_dict(payload_cross_shard)
            result = coordinator_leader_proxy.receive_participant_cross_shard_prepared(payload_dict, seq)
            return result
        except Exception as e:
            return None
    
    def send_coordinator_cross_shard_abort(self, client_request, seq):
        if not self.cluster.client_cluster_map:
            return None
        
        coordinator_cluster = get_cluster_for_client(client_request.sender, self.cluster.client_cluster_map)
        if not coordinator_cluster or not (coordinator_leader := coordinator_cluster.get_leader()):
            return None
        
        try:
            transaction = Transaction(
                sender=client_request.sender,
                receiver=client_request.receiver,
                amount=client_request.amount
            )
            
            payload_cross_shard = PayloadCrossShard(
                type=ResponseType.ABORT,
                t=transaction,
                m=client_request
            )
            
            coordinator_leader_proxy = ServerProxy(f'http://{coordinator_leader.host}:{coordinator_leader.port}')
            payload_dict = payload_cross_shard_to_dict(payload_cross_shard)
            result = coordinator_leader_proxy.receive_participant_cross_shard_abort(payload_dict, seq)
            return result
        except Exception as e:
            return None
    
    def receive_participant_cross_shard_prepared(self, payload_dict, seq):
        self._ensure_active()
        payload_cross_shard = dict_to_payload_cross_shard(payload_dict)
        client_request = payload_cross_shard.m
        
        self._stop_cross_shard_timer(seq)
        


        
        self.broadcast_accept_intra_shard(client_request, cross_shard_req_type=ResponseType.COMMIT, isParticipantCluster=False, seq=seq)
        
        return f"Cross-shard prepared received by leader {self.node_id}"
    
    def receive_participant_cross_shard_abort(self, payload_dict, seq):
        self._ensure_active()
        payload_cross_shard = dict_to_payload_cross_shard(payload_dict)
        client_request = payload_cross_shard.m
        
        self._stop_cross_shard_timer(seq)
        
        self.broadcast_accept_intra_shard(client_request, cross_shard_req_type=ResponseType.ABORT, isParticipantCluster=False, seq=seq)
        
        return f"Cross-shard abort received by leader {self.node_id}"
    
    def send_participat_cross_shard_comitted(self, client_request, seq):
        if not self.cluster.client_cluster_map:
            return None
        
        receiver_cluster = get_cluster_for_client(client_request.receiver, self.cluster.client_cluster_map)
        if not receiver_cluster or not (receiver_leader := receiver_cluster.get_leader()):
            return None
        
        try:
            transaction = Transaction(
                sender=client_request.sender,
                receiver=client_request.receiver,
                amount=client_request.amount
            )
            
            payload_cross_shard = PayloadCrossShard(
                type=ResponseType.COMMITTED,
                t=transaction,
                m=client_request
            )
            
            receiver_leader_proxy = ServerProxy(f'http://{receiver_leader.host}:{receiver_leader.port}')
            payload_dict = payload_cross_shard_to_dict(payload_cross_shard)
            result = receiver_leader_proxy.receive_participant_cross_shard_comitted(payload_dict, seq)
            return result
        except Exception as e:
            return None
    
    def send_participat_cross_shard_abort(self, client_request, receiver_leader, seq):
        try:
            transaction = Transaction(
                sender=client_request.sender,
                receiver=client_request.receiver,
                amount=client_request.amount
            )
            
            payload_cross_shard = PayloadCrossShard(
                type=ResponseType.ABORT,
                t=transaction,
                m=client_request
            )
            
            receiver_leader_proxy = ServerProxy(f'http://{receiver_leader.host}:{receiver_leader.port}')
            payload_dict = payload_cross_shard_to_dict(payload_cross_shard)
            result = receiver_leader_proxy.receive_coordinator_cross_shard_abort(payload_dict, seq)
            return result
        except Exception as e:
            return None
    
    def receive_participant_cross_shard_comitted(self, payload_dict, seq):
        self._ensure_active()
        payload_cross_shard = dict_to_payload_cross_shard(payload_dict)
        client_request = payload_cross_shard.m
        
        self.broadcast_accept_intra_shard(
            client_request,
            cross_shard_req_type=ResponseType.COMMIT,
            isParticipantCluster=True,
            seq=seq
        )
        
        time.sleep(0.2)
        
        with self.lock:

            commit_entry = LogEntry(
                type=LogType.C,
                status=LogStatus.C,
                ballot=self.cluster.get_ballot(),
                seq=seq,
                value=client_request
            )
            

            if seq in self.logs:
                self.logs[seq].append(commit_entry)
            else:

                self.logs[seq] = [commit_entry]
        
        return f"Cross-shard committed received by leader {self.node_id}"
    
    def receive_coordinator_cross_shard_abort(self, payload_dict, seq):
        self._ensure_active()
        payload_cross_shard = dict_to_payload_cross_shard(payload_dict)
        client_request = payload_cross_shard.m
        

        with self.lock:
            has_log = seq in self.logs and len(self.logs[seq]) > 0
        
        if has_log:

            self.broadcast_accept_intra_shard(
                client_request,
                cross_shard_req_type=ResponseType.ABORT,
                isParticipantCluster=True,
                seq=seq
            )
        else:

            if self.db and client_request:
                receiver_id = client_request.receiver
                self.db.unlock_account(receiver_id)
        
        return f"Cross-shard abort from coordinator received by leader {self.node_id}"
    



    
    def _send_response_to_client(self, response: ClientResponse):
        """Send response to client via XML-RPC"""
        try:

            client_port = 9000 + (response.clientID - 1)
            client_proxy = ServerProxy(f'http://127.0.0.1:{client_port}')
            response_dict = client_response_to_dict(response)
            result = client_proxy.receive_client_response(response_dict)
            return result
        except Exception as e:
            return None
    



    
    def _start_cross_shard_timer(self, seq, client_request, receiver_leader):
        def timeout_handler():
            participant_leader = None
            should_process = False
            with self.lock:

                if seq not in self.logs:
                    return
                log_entries = self.logs.get(seq, [])

                already_decided = False
                if log_entries:

                    if len(log_entries) > 1:

                        if log_entries[1].type == LogType.C and log_entries[1].status in (LogStatus.C, LogStatus.E):
                            already_decided = True

                        elif log_entries[1].type == LogType.AB and log_entries[1].status in (LogStatus.C, LogStatus.E):
                            already_decided = True

                    for entry in log_entries:
                        if entry.type == LogType.AB and entry.status in (LogStatus.C, LogStatus.E):
                            already_decided = True
                            break
                
                if already_decided:
                    return
                
                if seq in self.cross_shard_timers:
                    del self.cross_shard_timers[seq]
                    participant_leader = self.cross_shard_participant_leaders.pop(seq, None)
                    should_process = True
            if should_process:

                self.broadcast_accept_intra_shard(
                    client_request,
                    cross_shard_req_type=ResponseType.ABORT,
                    isParticipantCluster=False,
                    seq=seq
                )

                if participant_leader:
                    self.send_participat_cross_shard_abort(client_request, participant_leader, seq)
        
        timer = threading.Timer(self.cross_shard_timeout, timeout_handler)
        timer.daemon = True
        with self.lock:
            self.cross_shard_timers[seq] = timer
            self.cross_shard_participant_leaders[seq] = receiver_leader
        timer.start()
    
    def _stop_cross_shard_timer(self, seq):
        with self.lock:
            if seq in self.cross_shard_timers:
                timer = self.cross_shard_timers[seq]
                timer.cancel()
                del self.cross_shard_timers[seq]
            if seq in self.cross_shard_participant_leaders:
                del self.cross_shard_participant_leaders[seq]
    
    def _start_intra_shard_timer(self, seq, client_request):
        def timeout_handler():
            should_process = False
            with self.lock:
                if seq in self.intra_shard_timers:
                    del self.intra_shard_timers[seq]
                    should_process = True
            if should_process and self.db and client_request:
                sender_id = client_request.sender
                receiver_id = client_request.receiver
                self.db.unlock_accounts(sender_id, receiver_id)
                sender_balance = self.db.get_balance(sender_id)
                response = ClientResponse(
                    type=ResponseType.FAILURE,
                    timestamp=time.time(),
                    clientID=client_request.clientID,
                    balance=int(sender_balance) if sender_balance is not None else 0,
                    node_id=self.node_id
                )
                self._send_response_to_client(response)
        
        timer = threading.Timer(self.intra_shard_timeout, timeout_handler)
        timer.daemon = True
        with self.lock:
            self.intra_shard_timers[seq] = timer
        timer.start()
    
    def _stop_intra_shard_timer(self, seq):
        with self.lock:
            if seq in self.intra_shard_timers:
                timer = self.intra_shard_timers[seq]
                timer.cancel()
                del self.intra_shard_timers[seq]





    def create_new_view_log(self):
        with self.lock:
            if not self.logs:
                return
            new_ballot = None
            if self.cluster:
                new_ballot = Ballot(ballotID=self.cluster.ballot_id, nodeID=self.node_id)
            for _, entries in self.logs.items():
                for log_entry in entries:
                    new_log = NewViewAcceptLog(
                        ballot=new_ballot if new_ballot else log_entry.ballot,
                        seq=log_entry.seq,
                        value=log_entry.value
                    )
                    self.list_new_view_accept_logs.append(new_log)
        return

    def leader_election(self):
        if not self.cluster:
            return
        self.prepare()
        return

    def leader_election_result(self):
        with self.lock:
            return bool(self.leader_elected)

    def prepare(self):
        self.create_new_view_log()
        with self.lock:
            self.promises_received = {self.node_id}
        ballot = Ballot(ballotID=self.cluster.ballot_id, nodeID=self.node_id) if self.cluster else None
        payload = PayloadLeaderElection(
            type=ResponseType.PREPARE,
            ballot=ballot
        )
        payload_dict = payload_leader_election_to_dict(payload)
        acceptors = self.cluster.get_acceptors() if self.cluster else []
        for acceptor in acceptors:
            try:
                proxy = ServerProxy(f'http://{acceptor.host}:{acceptor.port}')
                proxy.prepare(payload_dict)
            except Exception:
                continue
        return

    def receive_prepare_ack(self, payload_dict):
        ack = dict_to_payload_leader_election_ack(payload_dict)
        acceptor_id = ack.acceptorID if ack and hasattr(ack, "acceptorID") else payload_dict.get("acceptorID", ack.ballot.nodeID if ack and ack.ballot else None)
        expected_ballot = Ballot(ballotID=self.cluster.ballot_id, nodeID=self.node_id) if self.cluster else None
        reached_quorum = False
        return_msg = f"Prepare ack received by leader {self.node_id}"
        with self.lock:
            if self.leader_elected:
                return f"Promises quorum reached for leader {self.node_id}"
            if expected_ballot and ack.ballot and ack.ballot.ballotID == expected_ballot.ballotID and ack.ballot.nodeID == expected_ballot.nodeID:

                self.promises_received.add(self.node_id)
                if acceptor_id is not None:
                    self.promises_received.add(acceptor_id)
                if ack.acplogs:
                    self.list_new_view_accept_logs.extend(ack.acplogs)
                if len(self.promises_received) >= self.cluster.quorum_size():

                    self.leader_elected = True
                    reached_quorum = True
                    return_msg = f"Promises quorum reached for leader {self.node_id}"
        if reached_quorum:

            self.start_heartbeat()

            for acceptor in self.cluster.get_acceptors():
                if hasattr(acceptor, '_reset_leader_watchdog'):
                    acceptor._reset_leader_watchdog()
            thread = threading.Thread(target=self.broadcast_new_view_logs, daemon=True)
            thread.start()
        return return_msg
    
    def merge_new_view_logs(self):
        with self.lock:
            if not self.list_new_view_accept_logs:
                return self.new_view_logs
            current_ballot = Ballot(ballotID=self.cluster.ballot_id, nodeID=self.node_id) if self.cluster else None
            highest_by_seq: Dict[int, NewViewAcceptLog | None] = {}

            for new_log in self.list_new_view_accept_logs:
                seq = new_log.seq
                highest_by_seq[seq] = NewViewAcceptLog(
                    ballot=current_ballot,
                    seq=seq,
                    value=new_log.value
                )

            for seq, log in highest_by_seq.items():
                self.new_view_logs[seq] = log

            max_seq = max(highest_by_seq.keys(), default=0)
            for seq in range(1, max_seq + 1):
                if seq not in self.new_view_logs:
                    self.new_view_logs[seq] = NewViewAcceptLog(
                        ballot=current_ballot,
                        seq=seq,
                        value=None
                    )
                

                if not hasattr(self, 'logs') or self.logs is None:
                    self.logs = {}
                
                if seq not in self.logs or not self.logs[seq] or len(self.logs[seq]) == 0:

                    log_entry = LogEntry(
                        type=LogType.IS,
                        status=LogStatus.A,
                        ballot=current_ballot,
                        seq=seq,
                        value=self.new_view_logs[seq].value
                    )
                    self.logs[seq] = [log_entry]
                else:

                    log_entry = self.logs[seq][0]

                    if log_entry.status == LogStatus.X or log_entry.status is None:
                        log_entry.status = LogStatus.A

            self.newview = self.new_view_logs
            return self.new_view_logs

    def broadcast_new_view_logs(self):
        merged_logs = self.merge_new_view_logs()
        if not merged_logs:
            return merged_logs

        def send_log(log: NewViewAcceptLog):
            try:
                if not log or not log.value:
                    return
                client_request = log.value
                existing_status = None
                with self.lock:
                    if log.seq in self.logs and self.logs[log.seq]:
                        existing_status = self.logs[log.seq][0].status
                


                if existing_status != LogStatus.E and self.db and client_request:
                    if client_request.sender is None or type(client_request.sender) is not int:
                        return
                    
                    if client_request.receiver is not None and type(client_request.receiver) is int:
                        sender_balance = self.db.get_balance(client_request.sender)
                        if sender_balance is not None:
                            receiver_balance = self.db.get_balance(client_request.receiver)
                            if receiver_balance is not None:
                                try:
                                    self.db.lock_accounts(client_request.sender, client_request.receiver)
                                except Exception as e:
                                    pass
                    elif client_request.receiver is None:
                        sender_balance = self.db.get_balance(client_request.sender)
                        if sender_balance is not None:
                            try:
                                self.db.lock_accounts(client_request.sender, client_request.sender)
                            except Exception as e:
                                pass
                
                self.broadcast_accept_intra_shard(
                    client_request=client_request,
                    cross_shard_req_type=None,
                    isParticipantCluster=False,
                    seq=log.seq,
                    new_view_log=log
                )
            except Exception as e:
                import traceback
                traceback.print_exc()
                raise


        logs_list = [(seq, log) for seq, log in merged_logs.items() if log]
        logs_list.sort(key=lambda x: x[0])
        
        if not logs_list:
            return merged_logs

        for seq, log in logs_list:
            try:
                send_log(log)
            except Exception as e:
                pass
        
        return merged_logs
    
