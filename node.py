import socket
import threading
from xmlrpc.server import SimpleXMLRPCServer
from xmlrpc.server import SimpleXMLRPCRequestHandler
from typing import Dict, List
from log_models import LogEntry

class QuietXMLRPCRequestHandler(SimpleXMLRPCRequestHandler):
    def log_message(self, format, *args):
        pass

class Node:
    def __init__(self, node_id, host='localhost', port=8000):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.server = None
        self.running = False
        self.server_thread = None
        self.logs: Dict[int, List[LogEntry]] = {}
        self.isNodeActive = True
        self.newview = None
    
    def start(self):
        self.server = SimpleXMLRPCServer((self.host, self.port), requestHandler=QuietXMLRPCRequestHandler, allow_none=True)
        self.server.register_instance(self)
        self.running = True
        
        def serve():
            self.server.serve_forever()
        
        self.server_thread = threading.Thread(target=serve, daemon=True)
        self.server_thread.start()
    
    def stop(self):
        """Stop the XML-RPC server and close connections"""
        self.running = False
        try:
            if hasattr(self, 'server') and self.server:
                self.server.shutdown()
                self.server.server_close()
        except:
            pass
    
    def get_node_id(self):
        return self.node_id
    
    def ping(self):
        return f"Node {self.node_id} is alive"
    
    def send_message(self, message):
        return f"Message received by node {self.node_id}"
    
    def PrintBalance(self, account_id):
        """Print balance for an account. Returns formatted string: n{node_id} : {balance}"""
        if not hasattr(self, 'db') or not self.db:
            result = f"n{self.node_id} : Database not available"
            print(result)
            return result
        
        balance = self.db.get_balance(account_id)
        if balance is not None:
            result = f"n{self.node_id} : {balance}"
        else:
            result = f"n{self.node_id} : Account not found"
        
        print(result)
        return result
    
    def PrintDB(self, account_ids=None):
        """Print database entries for specified account IDs. Returns formatted string."""
        result_lines = []
        
        if not hasattr(self, 'db') or not self.db:
            result_lines.append(f"Node {self.node_id} - Modified Accounts:")
            result_lines.append("")
            result_lines.append("┌──────┬─────────┬────────┐")
            result_lines.append("│  ID  │ Balance │ Locked │")
            result_lines.append("├──────┼─────────┼────────┤")
            result_lines.append("└──────┴─────────┴────────┘")
            return "\n".join(result_lines)
        
        results = self.db.get_accounts(account_ids)
        

        result_lines.append(f"Node {self.node_id} - Modified Accounts:")
        result_lines.append("")
        result_lines.append("┌──────┬─────────┬────────┐")
        result_lines.append("│  ID  │ Balance │ Locked │")
        result_lines.append("├──────┼─────────┼────────┤")
        
        if not results:
            result_lines.append("│ (no accounts)                    │")
        else:
            for account_id, balance, locked in results:
                result_lines.append(f"│ {account_id:>5} │ {balance:>7} │ {locked:>6} │")
        
        result_lines.append("└──────┴─────────┴────────┘")
        
        return "\n".join(result_lines)
    
    def PrintLog(self):
        result_lines = []
        
        if not hasattr(self, 'logs'):
            result_lines.append(f"\n📜 Log Entries - Node {self.node_id}")
            result_lines.append(f"  └─ Status            : Logs attribute not found")
            return "\n".join(result_lines)
        
        if not self.logs:
            result_lines.append(f"\n📜 Log Entries - Node {self.node_id}")
            result_lines.append(f"  └─ Status            : No log entries found")
            return "\n".join(result_lines)
        

        sorted_seqs = sorted(self.logs.keys())
        
        for seq in sorted_seqs:
            log_entries = self.logs[seq]
            
            for idx, log_entry in enumerate(log_entries):
                entry_lines = [
                    f"\n📜 Log Entry - Node {self.node_id}",
                    f"  ├─ Type              : {log_entry.type}",
                    f"  ├─ Status            : {log_entry.status.value if hasattr(log_entry.status, 'value') else log_entry.status}",
                    f"  ├─ Ballot ID         : {log_entry.ballot.ballotID}",
                    f"  ├─ Ballot Node        : {log_entry.ballot.nodeID}",
                    f"  ├─ Sequence Number   : {log_entry.seq}"
                ]
                
                if log_entry.value:
                    client_req = log_entry.value
                    entry_lines.extend([
                        f"  ├─ Client Sender     : {client_req.sender}",
                        f"  ├─ Client Receiver   : {client_req.receiver}",
                        f"  ├─ Client Amount     : {client_req.amount}",
                        f"  ├─ Client Timestamp  : {client_req.timestamp}",
                        f"  └─ Client ID         : {client_req.clientID}"
                    ])
                else:
                    entry_lines.append(f"  └─ ClientRequest     : None")
                
                for line in entry_lines:
                    result_lines.append(line)
        
        return "\n".join(result_lines)
    
    def PrintNewView(self):
        """Print new-view logs. Returns formatted string with NewView entries."""
        result_lines = []
        
        if not hasattr(self, 'newview') or self.newview is None:
            return ""
        

        sorted_seqs = sorted(self.newview.keys())
        
        for seq in sorted_seqs:
            log = self.newview[seq]
            if log is None:
                result_lines.append(f"NewView(seq={seq}, ballot=None, value=None)")
            else:
                ballot_id = log.ballot.ballotID if log.ballot else 0
                node_id = log.ballot.nodeID if log.ballot else 0
                ballot_str = f"{ballot_id}-{node_id}" if log.ballot else "None"
                
                if log.value:
                    value_str = f"{log.value.sender},{log.value.receiver},{log.value.amount}"
                else:
                    value_str = "None"
                
                result_lines.append(f"NewView(seq={seq}, ballot={ballot_str}, value={value_str})")
        
        result = "\n".join(result_lines)
        return result
