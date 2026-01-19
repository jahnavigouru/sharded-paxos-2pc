from node import Node
from client import Client
from cluster import Cluster
from shards import Shards
from log_models import ClientRequest, ResponseType
from utils import get_cluster_for_client
from dbconnection import DBConnection
from xmlrpc.client import ServerProxy
from concurrent.futures import ThreadPoolExecutor
from leader import Leader
from acceptor import Acceptor
from benchmark import BenchmarkConfig, BenchmarkRunner
import threading
import time
import csv
import ast
import re
import sys
import os
import shutil

client_cluster_map = None

def create_clusters(nodes, shard1, shard2, shard3):
    cluster1 = Cluster()
    cluster2 = Cluster()
    cluster3 = Cluster()
    
    total_nodes = len(nodes)
    nodes_per_cluster = total_nodes // 3
    
    for i in range(nodes_per_cluster):
        cluster1.add_node(nodes[i])
    
    for i in range(nodes_per_cluster, 2 * nodes_per_cluster):
        cluster2.add_node(nodes[i])
    
    for i in range(2 * nodes_per_cluster, 3 * nodes_per_cluster):
        cluster3.add_node(nodes[i])
    
    cluster1.set_leader(nodes[0])
    cluster2.set_leader(nodes[nodes_per_cluster])
    cluster3.set_leader(nodes[2 * nodes_per_cluster])
    
    cluster1.set_shard(shard1)
    cluster2.set_shard(shard2)
    cluster3.set_shard(shard3)
    
    return cluster1, cluster2, cluster3

def create_shards(max_client_id=9000):
    """Create shards WITHOUT creating any clients. Only store client IDs."""
    shard1 = Shards()
    shard2 = Shards()
    shard3 = Shards()
    
    clients_per_shard = max_client_id // 3
    


    for i in range(clients_per_shard):
        shard1.add_client(i + 1)
    
    for i in range(clients_per_shard, 2 * clients_per_shard):
        shard2.add_client(i + 1)
    
    for i in range(2 * clients_per_shard, 3 * clients_per_shard):
        shard3.add_client(i + 1)
    
    return shard1, shard2, shard3


def node_query_switch(nodes, modified_accounts=None, client_cluster_map=None, clusters=None, get_client=None, tx_history=None, shards=None):
    while True:
        print("\n" + "="*50)
        print("Node Query Menu")
        print("="*50)
        print("1. PrintBalance(id)")
        print("2. PrintDB()")
        print("3. PrintView()")
        print("4. PrintLog(node_id)")
        print("5. PrintReshard()")
        print("6. Performance()")
        print("7. Proceed to Next Test Case")
        print("8. Exit Program")
        
        choice = input("\nEnter your choice (1-8): ").strip()
        
        if choice == "7":
            print("✅ Moving to next test case...")
            return "NEXT_SET"
        
        if choice == "8":
            print("❌ Exiting program...")
            exit(0)
        
        if choice == "1":
            account_id = input("Enter account ID: ").strip()
            
            try:
                account_id = int(account_id)
                
                if not client_cluster_map:
                    print("Cluster map not available")
                    continue
                
                cluster = get_cluster_for_client(account_id, client_cluster_map)
                if not cluster:
                    print(f"Account {account_id} not found in any cluster")
                    continue
                
                cluster_nodes = cluster.get_nodes()
                
                def print_balance_on_node(node, account_id):
                    try:
                        node_proxy = ServerProxy(f'http://{node.host}:{node.port}')
                        node_proxy.PrintBalance(account_id)
                    except Exception as e:
                        print(f"Error calling PrintBalance on node {node.node_id}: {e}")
                
                with ThreadPoolExecutor(max_workers=len(cluster_nodes)) as executor:
                    futures = [executor.submit(print_balance_on_node, node, account_id) for node in cluster_nodes]
                    for future in futures:
                        future.result()
                        
            except ValueError:
                print("Invalid account ID")
            except Exception as e:
                print(f"Error: {e}")
    
        elif choice == "2":
            if not modified_accounts:
                print("No modified accounts to display")
                continue
            
            account_ids = list(modified_accounts)
            
            def get_node_db(node, account_ids):
                try:
                    node_proxy = ServerProxy(f'http://{node.host}:{node.port}')
                    result = node_proxy.PrintDB(account_ids)
                    return (node.node_id, result)
                except Exception as e:
                    return (node.node_id, f"Error: {e}")
            
            with ThreadPoolExecutor(max_workers=len(nodes)) as executor:
                futures = [executor.submit(get_node_db, node, account_ids) for node in nodes]
                results = []
                for future in futures:
                    results.append(future.result())
            
            results.sort(key=lambda x: x[0])
            for node_id, output in results:
                print(output)
        
        elif choice == "3":
            node_id = input("Enter node ID: ").strip()
            try:
                node_id = int(node_id)
                target_node = next((n for n in nodes if n.node_id == node_id), None)
                if not target_node:
                    print(f"Node {node_id} not found")
                    continue
                

                try:
                    node_proxy = ServerProxy(f'http://{target_node.host}:{target_node.port}')
                    result = node_proxy.PrintNewView()
                    if result:
                        print(result)
                    else:
                        print(f"No new-view data available on node {node_id}")
                except Exception as e:
                    print(f"Error calling PrintNewView on node {node_id}: {e}")
                    
            except ValueError:
                print("Invalid node ID")
            except Exception as e:
                print(f"Error: {e}")
        
        elif choice == "4":
            node_id = input("Enter node ID: ").strip()
            
            try:
                node_id = int(node_id)
                

                target_node = None
                for node in nodes:
                    if node.node_id == node_id:
                        target_node = node
                        break
                
                if not target_node:
                    print(f"Node {node_id} not found")
                    continue
                
                try:
                    node_proxy = ServerProxy(f'http://{target_node.host}:{target_node.port}')
                    result = node_proxy.PrintLog()
                    if result:
                        print(result)
                except Exception as e:
                    print(f"Error calling PrintLog on node {node_id}: {e}")
                    
            except ValueError:
                print("Invalid node ID")
            except Exception as e:
                print(f"Error: {e}")
        
        elif choice == "5":
            if clusters is None or client_cluster_map is None:
                print("Resharding requires clusters and client_cluster_map. Not available in this context.")
                continue
            if shards is None or len(shards) != 3:
                print("Resharding requires exactly 3 shards. Not available in this context.")
                continue
            if tx_history is None:
                tx_history = []
            PrintReshard(clusters, client_cluster_map, shards, tx_history)
        
        elif choice == "6":
            if clusters is None or get_client is None:
                print("Benchmark requires clusters and get_client function. Not available in this context.")
                continue
            Performance(nodes, clusters, get_client, client_cluster_map)
        
        else:
            print("Invalid choice")

def Performance(nodes, clusters, get_client, client_cluster_map):
    """
    Run synthetic benchmark with user-configurable parameters.
    Measures latency and throughput at the client side.
    """
    print("\n" + "="*60)
    print("Performance Benchmark")
    print("="*60)
    

    try:
        num_transactions = int(input("Enter number of transactions: ").strip())
        if num_transactions <= 0:
            print("Number of transactions must be positive")
            return
        
        read_only_pct_str = input("Enter read-only percentage (0.0-1.0, e.g., 0.5 for 50%): ").strip()
        read_only_pct = float(read_only_pct_str)
        if not 0.0 <= read_only_pct <= 1.0:
            print("Read-only percentage must be between 0.0 and 1.0")
            return
        
        cross_shard_pct_str = input("Enter cross-shard percentage for RW transactions (0.0-1.0, e.g., 0.3 for 30%): ").strip()
        cross_shard_pct = float(cross_shard_pct_str)
        if not 0.0 <= cross_shard_pct <= 1.0:
            print("Cross-shard percentage must be between 0.0 and 1.0")
            return
        
        skewness_str = input("Enter skewness (0.0-1.0, 0=uniform, 1=hotspot): ").strip()
        skewness = float(skewness_str)
        if not 0.0 <= skewness <= 1.0:
            print("Skewness must be between 0.0 and 1.0")
            return
        
    except ValueError:
        print("Invalid input. Please enter valid numbers.")
        return
    except KeyboardInterrupt:
        print("\nBenchmark cancelled.")
        return
    

    config = BenchmarkConfig(
        num_transactions=num_transactions,
        read_only_pct=read_only_pct,
        cross_shard_pct=cross_shard_pct,
        skewness=skewness,
        max_client_id=9000,
        num_threads=16,
        transfer_amount=1
    )
    


    

    time.sleep(2)
    

    runner = BenchmarkRunner(max_client_id=9000)
    

    print(f"\nRunning benchmark with {num_transactions} transactions...")
    print("This may take a while...\n")
    
    try:
        metrics = runner.run_benchmark(
            config,
            clusters,
            get_client,
            client_cluster_map
        )
        

        runner.print_results(metrics, config)
        
    except Exception as e:
        print(f"\nError during benchmark: {e}")
        import traceback
        traceback.print_exc()

def recreate_system():
    """Recreate the entire system from scratch - fresh nodes, clusters, shards, and DBs"""

    if os.path.exists("2PC_DB"):

        import glob
        for db_file in glob.glob("2PC_DB/*.db*"):
            try:
                os.remove(db_file)
            except:
                pass

        for db_file in glob.glob("2PC_DB/*.db-journal"):
            try:
                os.remove(db_file)
            except:
                pass
        for db_file in glob.glob("2PC_DB/*.db-wal"):
            try:
                os.remove(db_file)
            except:
                pass

        for attempt in range(5):
            try:
                shutil.rmtree("2PC_DB")
                break
            except (OSError, PermissionError) as e:
                if attempt < 4:
                    time.sleep(0.3)
                else:

                    time.sleep(1.0)
                    try:
                        shutil.rmtree("2PC_DB")
                    except:
                        pass
    

    time.sleep(0.2)
    os.makedirs("2PC_DB", exist_ok=True)
    

    new_nodes = []
    for i in range(9):
        n = Node(node_id=i+1, host='localhost', port=8000+i)
        n.start()
        new_nodes.append(n)
    

    shard1, shard2, shard3 = create_shards(max_client_id=9000)
    

    cluster1, cluster2, cluster3 = create_clusters(new_nodes, shard1, shard2, shard3)
    

    db_base_dir = "2PC_DB"
    cluster1.init_db_accounts(base_dir=db_base_dir)
    cluster2.init_db_accounts(base_dir=db_base_dir)
    cluster3.init_db_accounts(base_dir=db_base_dir)
    

    clients_per_shard = 9000 // 3
    c_map = {}
    for i in range(1, 9001):
        if i <= clients_per_shard:
            c_map[i] = cluster1
        elif i <= 2 * clients_per_shard:
            c_map[i] = cluster2
        else:
            c_map[i] = cluster3
    
    cluster1.set_client_cluster_map(c_map)
    cluster2.set_client_cluster_map(c_map)
    cluster3.set_client_cluster_map(c_map)
    

    return new_nodes, cluster1, cluster2, cluster3, c_map, (shard1, shard2, shard3)



def _old_reset_system_unused(nodes, clusters, client_pool):
    """Reset the entire system state between transaction sets"""
    print("\n" + "="*60)
    print("🔄 RESETTING SYSTEM STATE")
    print("="*60)
    sys.stdout.flush()


    reset_system.reset_counter = getattr(reset_system, "reset_counter", 0) + 1
    db_base_dir = os.path.join("2PC_DB", f"reset_{reset_system.reset_counter}")
    

    print("Clearing node state...", end=" ", flush=True)
    for node in nodes:

        if hasattr(node, 'logs'):
            node.logs.clear()
        

        if hasattr(node, 'newview'):
            node.newview = None
        

        node.isNodeActive = True
    print("✓", flush=True)
    

    print("Clearing leader/acceptor state...", end=" ", flush=True)
    for cluster in clusters:

        if hasattr(cluster, 'ballot_id'):
            cluster.ballot_id = 0
        

        leader = cluster.get_leader()
        if leader:
            if hasattr(leader, 'logs'):
                leader.logs.clear()
            if hasattr(leader, 'newview'):
                leader.newview = None
            if hasattr(leader, 'accepted_votes'):
                leader.accepted_votes.clear()
            if hasattr(leader, 'cross_shard_timers'):

                for timer in leader.cross_shard_timers.values():
                    if timer:
                        timer.cancel()
                leader.cross_shard_timers.clear()
            if hasattr(leader, 'intra_shard_timers'):

                for timer in leader.intra_shard_timers.values():
                    if timer:
                        timer.cancel()
                leader.intra_shard_timers.clear()
            if hasattr(leader, 'new_view_logs'):
                leader.new_view_logs.clear()
            if hasattr(leader, 'list_new_view_accept_logs'):
                leader.list_new_view_accept_logs.clear()
            if hasattr(leader, 'promises_received'):
                leader.promises_received.clear()
            if hasattr(leader, 'new_view_broadcasted'):
                leader.new_view_broadcasted.clear()
            if hasattr(leader, 'leader_elected'):
                leader.leader_elected = False
            if hasattr(leader, 'cross_shard_participant_leaders'):
                leader.cross_shard_participant_leaders.clear()
        

        for acceptor in cluster.get_acceptors():
            if hasattr(acceptor, 'logs'):
                acceptor.logs.clear()
            if hasattr(acceptor, 'newview'):
                acceptor.newview = None
            if hasattr(acceptor, 'current_ballot'):
                acceptor.current_ballot = None
    print("✓", flush=True)
    

    if not hasattr(reset_system, "seed_paths"):
        reset_system.seed_paths = {}
        os.makedirs("2PC_DB/seeds", exist_ok=True)
        for cluster_idx, cluster in enumerate(clusters, 1):
            shard = cluster.get_shard()
            if not shard:
                continue
            seed_path = os.path.join("2PC_DB", "seeds", f"cluster_{cluster_idx}_seed.db")
            accounts = [(client_id, 10) for client_id in shard.get_clients()]

            seed_db = DBConnection(seed_path)
            seed_db.init_accounts(accounts)
            seed_db.close()
            reset_system.seed_paths[cluster_idx] = seed_path


    print("Resetting databases...", flush=True)
    for cluster_idx, cluster in enumerate(clusters, 1):
        print(f"  Cluster {cluster_idx}: Clearing WAL and unlocking accounts...", end=" ", flush=True)


        leader = cluster.get_leader()
        if leader and hasattr(leader, 'db') and leader.db and leader.db.conn:
            try:
                leader.db.clear_all_wal()
                leader.db.unlock_all_accounts()
            except Exception as e:
                print(f"\n    Warning: Error resetting DB for leader {leader.node_id}: {e}", flush=True)
        
        for acceptor in cluster.get_acceptors():
            if hasattr(acceptor, 'db') and acceptor.db and acceptor.db.conn:
                try:
                    acceptor.db.clear_all_wal()
                    acceptor.db.unlock_all_accounts()
                except Exception as e:
                    print(f"\n    Warning: Error resetting DB for acceptor {acceptor.node_id}: {e}", flush=True)
        print("✓", flush=True)
        


        if leader and hasattr(leader, 'db') and leader.db:
            try:
                leader.db.close()
                leader.db = None
            except Exception as e:
                print(f"\n    Warning: Error closing leader {leader.node_id} DB: {e}", flush=True)
        
        for acceptor in cluster.get_acceptors():
            if hasattr(acceptor, 'db') and acceptor.db:
                try:
                    acceptor.db.close()
                    acceptor.db = None
                except Exception as e:
                    print(f"\n    Warning: Error closing acceptor {acceptor.node_id} DB: {e}", flush=True)
        

        print(f"  Cluster {cluster_idx}: Reinitializing accounts...", end=" ", flush=True)
        try:

            seed_path = reset_system.seed_paths.get(cluster_idx)
            if seed_path and os.path.exists(seed_path):
                nodes_to_init = []
                leader = cluster.get_leader()
                if leader:
                    nodes_to_init.append(leader)
                nodes_to_init.extend(cluster.get_acceptors())

                for node_like in nodes_to_init:
                    db_path = os.path.join(db_base_dir, f'2pc_node_{node_like.node_id}.db')
                    os.makedirs(os.path.dirname(db_path), exist_ok=True)
                    shutil.copy(seed_path, db_path)
                    node_like.db = DBConnection(db_path)
            else:
                cluster.init_db_accounts(base_dir=db_base_dir)
            print("✓", flush=True)
        except Exception as e:
            print(f"✗ Error: {e}", flush=True)
            import traceback
            traceback.print_exc()
        

        leader = cluster.get_leader()
        if leader:
            leader.leader_elected = True
    print("✓ All databases reset", flush=True)
    



    
    print("✅ System reset complete")
    print("="*60 + "\n")
    sys.stdout.flush()

def process_transactions(transaction_sequence, nodes, cluster1, cluster2, cluster3, client_cluster_map, get_client, live_nodes_set, tx_history=None):
    """Process a sequence of transactions (T, F, R entries)"""

    client_requests = []
    modified_accounts = set()
    

    if tx_history is None:
        tx_history = []
    
    for item_type, item_data in transaction_sequence:
        if item_type == 'T':
            transaction = item_data
            if isinstance(transaction, int):
                sender = transaction
                receiver = None
                amount = None
                is_read_only = True
            elif len(transaction) == 1:
                sender = transaction[0]
                receiver = None
                amount = None
                is_read_only = True
            else:
                sender, receiver, amount = transaction
                is_read_only = False
            
            client_request = ClientRequest(
                type=ResponseType.REQUEST,
                sender=sender,
                receiver=receiver,
                amount=amount,
                timestamp=time.time(),
                clientID=sender
            )
            client_requests.append((client_request, is_read_only))
            modified_accounts.add(sender)
            if receiver:
                modified_accounts.add(receiver)
    
    transaction_index = 0
    for item_type, item_data in transaction_sequence:
        if item_type == 'F':
            node_id = item_data
            for node in nodes:
                if node.node_id == node_id:
                    node.isNodeActive = False
            for cluster in [cluster1, cluster2, cluster3]:
                leader = cluster.get_leader()
                if leader and leader.node_id == node_id:
                    leader.isNodeActive = False
                for acceptor in cluster.get_acceptors():
                    if acceptor.node_id == node_id:
                        acceptor.isNodeActive = False
        elif item_type == 'R':
            node_id = item_data
            for node in nodes:
                if node.node_id == node_id:
                    node.isNodeActive = True
            for cluster in [cluster1, cluster2, cluster3]:
                leader = cluster.get_leader()
                if leader and leader.node_id == node_id:
                    leader.isNodeActive = True
                for acceptor in cluster.get_acceptors():
                    if acceptor.node_id == node_id:
                        acceptor.isNodeActive = True
        elif item_type == 'T':
            if transaction_index < len(client_requests):
                client_request, is_read_only = client_requests[transaction_index]
                transaction_index += 1
                
                sender_cluster = get_cluster_for_client(client_request.sender, client_cluster_map)
                
                if is_read_only:
                    sender_leader = sender_cluster.get_leader() if sender_cluster else None
                    sender_client = get_client(client_request.sender)
                    if sender_leader:
                        _ = sender_client.send_request_to_leader(sender_leader, client_request, isIntrashard=True, read_only=True)
                    else:
                        time.sleep(5)
                        sender_leader = sender_cluster.get_leader() if sender_cluster else None
                        if sender_leader:
                            _ = sender_client.send_request_to_leader(sender_leader, client_request, isIntrashard=True, read_only=True)
                else:
                    receiver_cluster = get_cluster_for_client(client_request.receiver, client_cluster_map)
                    
                    if sender_cluster == receiver_cluster:
                        sender_leader = sender_cluster.get_leader() if sender_cluster else None
                        sender_client = get_client(client_request.sender)
                        
                        if sender_leader:
                            _ = sender_client.send_request_to_leader(sender_leader, client_request, isIntrashard=True, read_only=False)

                            if tx_history is not None:
                                tx_history.append(client_request)
                        else:
                            time.sleep(5)
                            sender_leader = sender_cluster.get_leader() if sender_cluster else None
                            if sender_leader:
                                _ = sender_client.send_request_to_leader(sender_leader, client_request, isIntrashard=True, read_only=False)

                                if tx_history is not None:
                                    tx_history.append(client_request)
                    else:
                        sender_leader = sender_cluster.get_leader() if sender_cluster else None
                        sender_client = get_client(client_request.sender)
                        
                        if sender_leader:
                            _ = sender_client.send_request_to_leader(sender_leader, client_request, isIntrashard=False, read_only=False)

                            if tx_history is not None:
                                tx_history.append(client_request)
                        else:
                            time.sleep(5)
                            sender_leader = sender_cluster.get_leader() if sender_cluster else None
                            if sender_leader:
                                _ = sender_client.send_request_to_leader(sender_leader, client_request, isIntrashard=False, read_only=False)

                                if tx_history is not None:
                                    tx_history.append(client_request)
                

                if not is_read_only and sender_cluster == receiver_cluster and tx_history is not None:
                    tx_history.append(client_request)
                
                time.sleep(1)
    
    return modified_accounts

def main():

    MAX_CLIENT_POOL = 50
    client_pool = {}
    client_pool_lock = threading.Lock()

    def get_client(client_id):
        """
        Get a pooled client for the given client_id.
        Uses modulo to map all 9000 logical client IDs to max 50 physical clients.
        This prevents socket exhaustion while maintaining full functionality.
        """
        pool_key = client_id % MAX_CLIENT_POOL
        
        with client_pool_lock:
            if pool_key not in client_pool:


                port = 9000 + pool_key
                client = Client(client_id=pool_key, host='localhost', port=port)
                client.start()
                client_pool[pool_key] = client
        
        return client_pool[pool_key]
    
    csv_file_path = 'testcase/CSE535-F25-Project-3-New-Testcases.csv'
    all_sets = {}
    set_live_nodes = {}
    
    with open(csv_file_path, 'r') as f:
        reader = csv.DictReader(f)
        current_set_number = None
        
        for row in reader:
            set_number_str = row.get('Set Number', '').strip()
            transactions_str = row.get('Transactions', '').strip()
            live_nodes_str = row.get('Live Nodes', '').strip()
            

            if set_number_str:
                try:
                    current_set_number = int(set_number_str)
                    if current_set_number not in all_sets:
                        all_sets[current_set_number] = []
                        set_live_nodes[current_set_number] = set()
                except ValueError:
                    pass
            

            if current_set_number is None:
                continue
            

            if transactions_str:
                if transactions_str.startswith('F(') and transactions_str.endswith(')'):
                    node_fail_match = re.search(r'F\(n(\d+)\)', transactions_str)
                    if node_fail_match:
                        node_id = int(node_fail_match.group(1))
                        all_sets[current_set_number].append(('F', node_id))
                elif transactions_str.startswith('R(') and transactions_str.endswith(')'):
                    node_recovery_match = re.search(r'R\(n(\d+)\)', transactions_str)
                    if node_recovery_match:
                        node_id = int(node_recovery_match.group(1))
                        all_sets[current_set_number].append(('R', node_id))
                else:
                    try:
                        transaction_tuple = ast.literal_eval(transactions_str)
                        all_sets[current_set_number].append(('T', transaction_tuple))
                    except:
                        if transactions_str.startswith('(') and transactions_str.endswith(')'):
                            content = transactions_str[1:-1].strip()
                            if content:
                                try:
                                    transaction_tuple = ast.literal_eval(transactions_str)
                                    all_sets[current_set_number].append(('T', transaction_tuple))
                                except:
                                    single_value = int(content)
                                    all_sets[current_set_number].append(('T', single_value))
            

            if live_nodes_str:
                live_nodes_match = re.search(r'\[(.*?)\]', live_nodes_str)
                if live_nodes_match:
                    nodes_str = live_nodes_match.group(1)
                    node_list = [n.strip() for n in nodes_str.split(',')]
                    for node_str in node_list:
                        if node_str.startswith('n'):
                            node_num = int(node_str[1:])
                            set_live_nodes[current_set_number].add(node_num)
    


    print(f"Client pool initialized (max {MAX_CLIENT_POOL} clients, serving all 9000 logical client IDs)")
    

    all_modified_accounts = set()
    tx_history = []
    nodes = None
    cluster1 = cluster2 = cluster3 = None
    
    for set_number in sorted(all_sets.keys()):
        print(f"\n{'='*60}")
        print(f"===== READY TO PROCESS SET {set_number} =====")
        print(f"{'='*60}")
        print("\n➡️  Press ENTER to continue to the next test case...")
        input()
        

        if nodes:

            try:
                for cluster in [cluster1, cluster2, cluster3]:
                    if cluster:
                        leader = cluster.get_leader()
                        if leader and hasattr(leader, 'db') and leader.db:
                            try:
                                leader.db.close()
                                leader.db = None
                            except:
                                pass
                        for acceptor in cluster.get_acceptors():
                            if hasattr(acceptor, 'db') and acceptor.db:
                                try:
                                    acceptor.db.close()
                                    acceptor.db = None
                                except:
                                    pass
            except:
                pass
            

            for node in nodes:
                try:
                    node.stop()
                except:
                    pass
            

            time.sleep(2.0)
        

        nodes, cluster1, cluster2, cluster3, client_cluster_map, (shard1, shard2, shard3) = recreate_system()
        

        live_nodes_set = set_live_nodes.get(set_number, set())
        if not live_nodes_set:
            live_nodes_set = {1, 2, 3, 4, 5, 6, 7, 8, 9}
        

        for node in nodes:
            if node.node_id in live_nodes_set:
                node.isNodeActive = True
            else:
                node.isNodeActive = False
        

        for cluster in [cluster1, cluster2, cluster3]:
            leader = cluster.get_leader()
            if leader:
                leader.isNodeActive = leader.node_id in live_nodes_set
            for acceptor in cluster.get_acceptors():
                acceptor.isNodeActive = acceptor.node_id in live_nodes_set
        

        transaction_sequence = all_sets[set_number]
        

        print(f"\nProcessing {len(transaction_sequence)} items in Set {set_number}...")
        modified_accounts = process_transactions(
            transaction_sequence,
            nodes,
            cluster1, cluster2, cluster3,
            client_cluster_map,
            get_client,
            live_nodes_set,
            tx_history=tx_history
        )
        all_modified_accounts.update(modified_accounts)
        

        time.sleep(6)
        
        print(f"\n✅ Set {set_number} processing complete")
        

        result = node_query_switch(nodes, all_modified_accounts, client_cluster_map, [cluster1, cluster2, cluster3], get_client, tx_history=tx_history, shards=[shard1, shard2, shard3])
        if result == "NEXT_SET":
            continue
    

    try:
        for node in nodes:
            try:
                node.stop()
            except:
                pass
    except:
        pass

def get_cluster_by_name(name, clusters):
    """
    Return cluster object for 'c1','c2','c3'.
    Expected mapping: 'c1' -> clusters[0], 'c2' -> clusters[1], 'c3' -> clusters[2]
    """
    name_lower = name.lower()
    if name_lower == 'c1':
        return clusters[0] if len(clusters) > 0 else None
    elif name_lower == 'c2':
        return clusters[1] if len(clusters) > 1 else None
    elif name_lower == 'c3':
        return clusters[2] if len(clusters) > 2 else None
    return None

def PrintReshard(clusters, client_cluster_map, shards, tx_history):
    """
    Trigger the resharding operation.
    Uses transaction history to compute a better shard mapping, moves records between databases,
    and updates all in-memory mappings.
    """
    from collections import defaultdict
    

    if not tx_history:
        print("No read-write transaction history available; skipping resharding.")
        return
    

    def get_cluster_name(cluster):
        """Map cluster object to name 'c1', 'c2', or 'c3'"""
        try:
            idx = clusters.index(cluster)
            return f"c{idx+1}"
        except ValueError:
            return None
    

    interactions = defaultdict(lambda: defaultdict(int))
    
    for req in tx_history:
        s = req.sender
        r = req.receiver
        if r is None:
            continue
        

        sender_cluster = get_cluster_for_client(s, client_cluster_map)
        receiver_cluster = get_cluster_for_client(r, client_cluster_map)
        
        if not sender_cluster or not receiver_cluster:
            continue
        
        sender_cluster_name = get_cluster_name(sender_cluster)
        receiver_cluster_name = get_cluster_name(receiver_cluster)
        
        if not sender_cluster_name or not receiver_cluster_name:
            continue
        

        interactions[s][receiver_cluster_name] += 1

        interactions[r][sender_cluster_name] += 1
    

    current_assignment = {}
    for acc_id in range(1, 9001):
        cluster = get_cluster_for_client(acc_id, client_cluster_map)
        if cluster:
            cluster_name = get_cluster_name(cluster)
            if cluster_name:
                current_assignment[acc_id] = cluster_name
            else:

                current_assignment[acc_id] = 'c1'
        else:

            if acc_id <= 3000:
                current_assignment[acc_id] = 'c1'
            elif acc_id <= 6000:
                current_assignment[acc_id] = 'c2'
            else:
                current_assignment[acc_id] = 'c3'
    

    new_assignment = current_assignment.copy()
    cluster_sizes = {'c1': 0, 'c2': 0, 'c3': 0}
    

    for acc_id in range(1, 9001):
        cluster_sizes[current_assignment[acc_id]] += 1
    

    candidates = []
    for acc_id in range(1, 9001):
        current_cluster = current_assignment[acc_id]
        scores = {
            'c1': interactions[acc_id]['c1'],
            'c2': interactions[acc_id]['c2'],
            'c3': interactions[acc_id]['c3']
        }
        

        best_cluster = max(scores, key=lambda c: (scores[c], -['c1', 'c2', 'c3'].index(c)))
        

        if scores[current_cluster] == scores[best_cluster]:
            best_cluster = current_cluster
        

        gain = scores[best_cluster] - scores[current_cluster]
        candidates.append((acc_id, current_cluster, best_cluster, gain))
    

    candidates.sort(key=lambda x: x[3], reverse=True)
    

    for acc_id, old_cluster, best_cluster, gain in candidates:
        if best_cluster == old_cluster:

            continue
        

        if cluster_sizes[best_cluster] >= 3000:

            continue
        

        new_assignment[acc_id] = best_cluster
        cluster_sizes[old_cluster] -= 1
        cluster_sizes[best_cluster] += 1
    

    moves = []
    for acc_id in range(1, 9001):
        old_c = current_assignment[acc_id]
        new_c = new_assignment[acc_id]
        if old_c != new_c:
            moves.append((acc_id, old_c, new_c))
    
    if not moves:
        print("Resharding computed but no accounts need to be moved.")
        return
    

    for acc_id, old_name, new_name in moves:
        src_cluster = get_cluster_by_name(old_name, clusters)
        dst_cluster = get_cluster_by_name(new_name, clusters)
        
        if not src_cluster or not dst_cluster:
            print(f"Warning: Could not find clusters for move ({acc_id}, {old_name}, {new_name})")
            continue
        

        src_leader = src_cluster.get_leader()
        if not src_leader or not hasattr(src_leader, "db") or src_leader.db is None:
            print(f"Warning: Source leader DB unavailable for account {acc_id}")
            continue
        

        account_rows = src_leader.db.get_accounts([acc_id])
        if not account_rows:

            balance = 10
            locked = 0
        else:
            row_id, balance, locked = account_rows[0]
        

        try:
            dst_leader = dst_cluster.get_leader()
            if dst_leader and hasattr(dst_leader, "db") and dst_leader.db:
                dst_leader.db.upsert_account(acc_id, balance, locked)
            
            for acceptor in dst_cluster.get_acceptors():
                if hasattr(acceptor, "db") and acceptor.db:
                    acceptor.db.upsert_account(acc_id, balance, locked)
        except Exception as e:
            print(f"Warning: Error inserting account {acc_id} into destination cluster: {e}")
        

        try:
            if src_leader and hasattr(src_leader, "db") and src_leader.db:
                src_leader.db.delete_account(acc_id)
            
            for acceptor in src_cluster.get_acceptors():
                if hasattr(acceptor, "db") and acceptor.db:
                    acceptor.db.delete_account(acc_id)
        except Exception as e:
            print(f"Warning: Error deleting account {acc_id} from source cluster: {e}")
    

    

    client_cluster_map.clear()
    for acc_id in range(1, 9001):
        cluster_name = new_assignment[acc_id]
        cluster_obj = get_cluster_by_name(cluster_name, clusters)
        if cluster_obj:
            client_cluster_map[acc_id] = cluster_obj
    

    for cluster in clusters:
        cluster.set_client_cluster_map(client_cluster_map)
    

    for acc_id, old_name, new_name in moves:

        shard_map = {'c1': 0, 'c2': 1, 'c3': 2}
        src_shard_idx = shard_map.get(old_name)
        dst_shard_idx = shard_map.get(new_name)
        
        if src_shard_idx is not None and dst_shard_idx is not None:
            try:
                shards[src_shard_idx].move_id(acc_id, shards[dst_shard_idx])
            except Exception as e:
                print(f"Warning: Error moving account {acc_id} in shards: {e}")
    

    print("==============================================")
    print("Resharding complete. Moved records:")
    print("(id, sourceCluster, destinationCluster)")
    print("==============================================")
    for acc_id, old_c, new_c in moves:
        print(f"({acc_id}, {old_c}, {new_c})")
    print("==============================================")

if __name__ == "__main__":
    main()
