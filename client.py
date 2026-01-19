import socket
from xmlrpc.client import ServerProxy
from xmlrpc.server import SimpleXMLRPCServer
from xmlrpc.server import SimpleXMLRPCRequestHandler
from log_models import ClientRequest, ClientResponse
from utils import client_request_to_dict, dict_to_client_response
import threading

class QuietXMLRPCRequestHandler(SimpleXMLRPCRequestHandler):
    def log_message(self, format, *args):
        pass

class Client:
    def __init__(self, client_id, host='localhost', port=9000):
        self.client_id = client_id
        self.host = host
        self.port = port
        self.proxy = None
        self.server = None
        self.running = False
        self.server_thread = None
    
    def connect(self, node_host='localhost', node_port=8000):
        try:
            self.proxy = ServerProxy(f'http://{node_host}:{node_port}')
            result = self.proxy.ping()
            return True
        except Exception as e:
            return False
    
    def start(self):
        try:
            self.server = SimpleXMLRPCServer(('127.0.0.1', self.port), requestHandler=QuietXMLRPCRequestHandler, allow_none=True)
            self.server.register_instance(self)
            self.running = True
            
            def serve():
                self.server.serve_forever()
            
            self.server_thread = threading.Thread(target=serve, daemon=True)
            self.server_thread.start()
        except Exception as e:
            raise
    
    def stop(self):
        self.running = False
        if self.server:
            self.server.shutdown()
    
    def disconnect(self):
        self.proxy = None
        if self.server:
            self.stop()
    
    def send_request_to_leader(self, leader, client_request, isIntrashard, read_only=False):
        try:
            leader_proxy = ServerProxy(f'http://{leader.host}:{leader.port}')
            request_dict = client_request_to_dict(client_request)
            if isIntrashard:
                result = leader_proxy.handle_intra_shard_client_request(request_dict, read_only)
            else:
                result = leader_proxy.handle_cross_shard_client_request(request_dict, read_only)
            
            return result
        except Exception as e:
            return None
    
    def receive_client_response(self, response_dict):
        try:
            response = dict_to_client_response(response_dict)
            return f"Response received by client {self.client_id}"
        except Exception as e:
            return f"Error processing response: {e}"

