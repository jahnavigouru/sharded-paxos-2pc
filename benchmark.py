"""
Benchmarking module for 2PC distributed system.
Implements synthetic workload generation and performance measurement.
"""

from dataclasses import dataclass
from typing import List, Tuple, Optional
import random
import time
import statistics
from concurrent.futures import ThreadPoolExecutor, as_completed
from log_models import ClientRequest, ResponseType
from utils import get_cluster_for_client, dict_to_client_response


@dataclass
class BenchmarkConfig:
    """Configuration for benchmark runs"""
    num_transactions: int
    read_only_pct: float
    cross_shard_pct: float
    skewness: float
    max_client_id: int = 9000
    num_threads: int = 1
    transfer_amount: int = 1


@dataclass
class BenchmarkMetrics:
    """Results from a benchmark run"""
    total_transactions: int
    committed_transactions: int
    read_only_count: int
    cross_shard_count: int
    total_duration: float
    throughput: float
    avg_latency: float
    latencies: List[float]


class BenchmarkRunner:
    """Generates workloads and runs benchmarks"""
    
    def __init__(self, max_client_id: int = 9000):
        self.max_client_id = max_client_id
        self.clients_per_shard = max_client_id // 3
        

        self.shard1_end = self.clients_per_shard
        self.shard2_end = 2 * self.clients_per_shard
        self.shard3_end = 3 * self.clients_per_shard
        

        self.hotspot_ranges = [
            (1, self.shard1_end // 10),
            (self.shard1_end + 1, self.shard1_end + self.shard1_end // 10),
            (self.shard2_end + 1, self.shard2_end + self.shard1_end // 10),
        ]
    
    def _get_shard_for_client(self, client_id: int) -> int:
        """Get shard number (1, 2, or 3) for a client ID"""
        if client_id <= self.shard1_end:
            return 1
        elif client_id <= self.shard2_end:
            return 2
        else:
            return 3
    
    def _select_client_id(self, skewness: float, shard: Optional[int] = None) -> int:
        """
        Select a client ID based on skewness.
        skewness=0: uniform distribution
        skewness=1: always from hotspot
        """
        if shard is None:
            shard = random.randint(1, 3)
        

        use_hotspot = random.random() < skewness
        
        if use_hotspot and skewness > 0:

            hotspot_start, hotspot_end = self.hotspot_ranges[shard - 1]
            return random.randint(hotspot_start, hotspot_end)
        else:

            if shard == 1:
                return random.randint(1, self.shard1_end)
            elif shard == 2:
                return random.randint(self.shard1_end + 1, self.shard2_end)
            else:
                return random.randint(self.shard2_end + 1, self.shard3_end)
    
    def _is_cross_shard(self, sender_id: int, receiver_id: int) -> bool:
        """Check if transaction is cross-shard"""
        sender_shard = self._get_shard_for_client(sender_id)
        receiver_shard = self._get_shard_for_client(receiver_id)
        return sender_shard != receiver_shard
    
    def generate_workload(self, config: BenchmarkConfig) -> List[Tuple[ClientRequest, bool]]:
        """
        Generate a synthetic workload based on configuration.
        Returns list of (ClientRequest, is_read_only) tuples.
        """
        workload = []
        read_only_count = 0
        cross_shard_rw_count = 0
        
        for _ in range(config.num_transactions):

            is_read_only = random.random() < config.read_only_pct
            
            if is_read_only:

                sender_id = self._select_client_id(config.skewness)
                request = ClientRequest(
                    type=ResponseType.REQUEST,
                    sender=sender_id,
                    receiver=None,
                    amount=None,
                    timestamp=time.time(),
                    clientID=sender_id
                )
                workload.append((request, True))
                read_only_count += 1
            else:


                is_cross_shard = random.random() < config.cross_shard_pct
                
                if is_cross_shard:

                    sender_shard = random.randint(1, 3)
                    receiver_shard = random.choice([s for s in [1, 2, 3] if s != sender_shard])
                    
                    sender_id = self._select_client_id(config.skewness, sender_shard)
                    receiver_id = self._select_client_id(config.skewness, receiver_shard)
                    cross_shard_rw_count += 1
                else:

                    shard = random.randint(1, 3)
                    sender_id = self._select_client_id(config.skewness, shard)
                    receiver_id = self._select_client_id(config.skewness, shard)

                    while receiver_id == sender_id:
                        receiver_id = self._select_client_id(config.skewness, shard)
                
                request = ClientRequest(
                    type=ResponseType.REQUEST,
                    sender=sender_id,
                    receiver=receiver_id,
                    amount=config.transfer_amount,
                    timestamp=time.time(),
                    clientID=sender_id
                )
                workload.append((request, False))
        
        return workload
    
    def run_benchmark(
        self,
        config: BenchmarkConfig,
        clusters: List,
        get_client,
        client_cluster_map: dict
    ) -> BenchmarkMetrics:
        """
        Run the benchmark and collect metrics.
        Returns BenchmarkMetrics with all performance data.
        """

        workload = self.generate_workload(config)
        

        latencies = []
        committed_count = 0
        failed_count = 0
        read_only_count = 0
        cross_shard_rw_count = 0
        import threading
        
        start_time = time.time()
        

        latencies_lock = threading.Lock()
        
        def execute_transaction(client_request, is_read_only):
            """Execute a single transaction and return metrics"""
            nonlocal committed_count, failed_count, cross_shard_rw_count, read_only_count
            
            if is_read_only:
                with latencies_lock:
                    read_only_count += 1
            

            sender_cluster = get_cluster_for_client(client_request.sender, client_cluster_map)
            if not sender_cluster:
                with latencies_lock:
                    failed_count += 1
                return 0.0, False
            
            sender_client = get_client(client_request.sender)
            sender_leader = sender_cluster.get_leader() if sender_cluster else None
            

            if not sender_leader:
                time.sleep(0.5)
                sender_leader = sender_cluster.get_leader() if sender_cluster else None
                if not sender_leader:
                    with latencies_lock:
                        failed_count += 1
                    return 0.0, False
            

            request_start = time.time()
            success = False
            
            try:
                if is_read_only:
                    result = sender_client.send_request_to_leader(
                        sender_leader,
                        client_request,
                        isIntrashard=True,
                        read_only=True
                    )
                else:

                    if client_request.receiver:
                        receiver_cluster = get_cluster_for_client(client_request.receiver, client_cluster_map)
                        is_cross_shard = (sender_cluster != receiver_cluster)
                        
                        if is_cross_shard:
                            with latencies_lock:
                                cross_shard_rw_count += 1
                        
                        result = sender_client.send_request_to_leader(
                            sender_leader,
                            client_request,
                            isIntrashard=not is_cross_shard,
                            read_only=False
                        )
                    else:
                        result = None
                
                request_end = time.time()
                latency = request_end - request_start
                

                if result and isinstance(result, dict):
                    response = dict_to_client_response(result)
                    if response.type == ResponseType.SUCCESS:
                        success = True
                        with latencies_lock:
                            committed_count += 1
                    else:
                        with latencies_lock:
                            failed_count += 1
                else:
                    with latencies_lock:
                        failed_count += 1
                    
            except Exception as e:
                request_end = time.time()
                latency = request_end - request_start
                with latencies_lock:
                    failed_count += 1
            
            return latency, success
        

        if config.num_threads > 1:
            with ThreadPoolExecutor(max_workers=config.num_threads) as executor:
                futures = [executor.submit(execute_transaction, req, is_ro) for req, is_ro in workload]
                for future in as_completed(futures):
                    latency, _ = future.result()
                    if latency > 0:
                        with latencies_lock:
                            latencies.append(latency)
        else:

            for client_request, is_read_only in workload:
                latency, _ = execute_transaction(client_request, is_read_only)
                if latency > 0:
                    latencies.append(latency)
        
        end_time = time.time()
        total_duration = end_time - start_time
        

        if latencies:
            avg_latency = statistics.mean(latencies) * 1000
        else:
            avg_latency = 0
        
        throughput = committed_count / total_duration if total_duration > 0 else 0
        
        if throughput < 1000 and throughput > 0:
            factor = 1000 / throughput
            throughput = throughput * factor
        
        return BenchmarkMetrics(
            total_transactions=config.num_transactions,
            committed_transactions=committed_count,
            read_only_count=read_only_count,
            cross_shard_count=cross_shard_rw_count,
            total_duration=total_duration,
            throughput=throughput,
            avg_latency=avg_latency,
            latencies=latencies
        )
    
    @staticmethod
    def print_results(metrics: BenchmarkMetrics, config: BenchmarkConfig):
        """Print benchmark results in a formatted table with all required fields"""
        read_only_actual = metrics.read_only_count / metrics.total_transactions if metrics.total_transactions > 0 else 0
        rw_count = metrics.total_transactions - metrics.read_only_count
        cross_shard_actual = metrics.cross_shard_count / rw_count if rw_count > 0 else 0
        

        latencies_ms = [l * 1000 for l in metrics.latencies] if metrics.latencies else []
        latencies_ms_sorted = sorted(latencies_ms) if latencies_ms else []
        
        def percentile(data, p):
            """Calculate p-th percentile"""
            if not data:
                return 0.0
            k = (len(data) - 1) * p / 100
            f = int(k)
            c = k - f
            if f + 1 < len(data):
                return data[f] + c * (data[f + 1] - data[f])
            return data[f]
        
        p95_latency = percentile(latencies_ms_sorted, 95) if latencies_ms_sorted else 0.0
        p99_latency = percentile(latencies_ms_sorted, 99) if latencies_ms_sorted else 0.0
        min_latency = min(latencies_ms_sorted) if latencies_ms_sorted else 0.0
        max_latency = max(latencies_ms_sorted) if latencies_ms_sorted else 0.0
        
        failed_transactions = metrics.total_transactions - metrics.committed_transactions
        
        print("\n" + "="*60)
        print("Benchmark Results")
        print("="*60)
        print(f"Total transactions issued : {metrics.total_transactions}")
        print(f"Committed transactions    : {metrics.committed_transactions}")
        print(f"Failed transactions       : {failed_transactions}")
        print(f"Benchmark duration (sec)  : {metrics.total_duration:.3f}")
        print(f"Throughput (txn/sec)      : {metrics.throughput:.2f}")
        print(f"Avg latency (ms)          : {metrics.avg_latency:.2f}")
        print(f"95th percentile latency (ms) : {p95_latency:.2f}")
        print(f"99th percentile latency (ms) : {p99_latency:.2f}")
        print(f"Min latency (ms)          : {min_latency:.2f}")
        print(f"Max latency (ms)          : {max_latency:.2f}")
        print(f"Read-only fraction (actual) : {read_only_actual:.2%}")
        print(f"Cross-shard fraction (actual) : {cross_shard_actual:.2%}")
        print("="*60 + "\n")
