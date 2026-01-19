class Shards:
    def __init__(self):
        self.clients = []
    
    def add_client(self, client):
        """Add a client to the shard"""
        self.clients.append(client)
    
    def remove_client(self, client):
        """Remove a client from the shard"""
        if client in self.clients:
            self.clients.remove(client)
    
    def get_clients(self):
        """Get all clients in the shard"""
        return self.clients
    
    def move_id(self, id, dest_shard):
        """Move a client ID from this shard to the destination shard"""
        if id in self.clients:
            self.clients.remove(id)
            dest_shard.add_client(id)

            self.clients.sort()
            dest_shard.clients.sort()

