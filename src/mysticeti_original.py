# Mysticeti Consensus Algorithm:
# Node 5, Transaction 10 (With Byzantine Nodes)

# ------------------ Imports ------------------
import uuid
import random
import time
import threading
from collections import defaultdict

# ------------------ Logs ------------------
latency_log = []
processing_log = []

# ------------------ Transaction ------------------


class Transaction:
    def __init__(self, data, parents=None):
        self.id = str(uuid.uuid4())
        self.data = data
        self.parents = parents if parents else []
        self.created_time = time.time()
        self.processed_time = None
        self.confirmed_time = None
        self.confirmed = False

# ------------------ DAG ------------------


class DAG:
    def __init__(self):
        self.graph = {}
        self.children = defaultdict(list)

    def add_transaction(self, tx):
        self.graph[tx.id] = tx
        for p in tx.parents:
            self.children[p].append(tx.id)

# ------------------ Node ------------------


class Node:
    def __init__(self, node_id, network, byzantine=False):
        self.node_id = node_id
        self.dag = DAG()
        self.network = network
        self.seen = set()
        self.byzantine = byzantine

    def create_transaction(self, data):
        parents = list(self.dag.graph.keys())[-2:]
        tx = Transaction(data, parents)
        self.dag.add_transaction(tx)
        self.seen.add(tx.id)
        self.network.broadcast(self, tx)
        return tx

    def receive_transaction(self, tx):
        if tx.id in self.seen:
            return

        # ---------------- Byzantine behavior ----------------
        if self.byzantine:
            if random.random() < 0.3:      # drop transaction
                return
            if random.random() < 0.2:      # tamper data
                tx.data = f"Tampered-{tx.data}"
        # ----------------------------------------------------

        self.dag.add_transaction(tx)
        self.seen.add(tx.id)

        if tx.processed_time is None:
            tx.processed_time = time.time()

        self.network.broadcast(self, tx)

    def prepare(self, tx_id):
        if self.byzantine:
            return False   # malicious node refuses to vote
        return tx_id in self.dag.graph

    def commit(self, tx_id):
        if tx_id not in self.dag.graph:
            return
        tx = self.dag.graph[tx_id]
        if not tx.confirmed:
            tx.confirmed_time = time.time()
            tx.confirmed = True

# ------------------ Network ------------------


class Network:
    def __init__(self, num_nodes, byzantine_fraction=0.0):
        self.nodes = []
        for i in range(num_nodes):
            is_byzantine = random.random() < byzantine_fraction
            self.nodes.append(Node(i, self, byzantine=is_byzantine))

    def broadcast(self, sender, tx):
        for node in self.nodes:
            if node != sender:
                delay = random.uniform(0.05, 0.25)
                threading.Timer(delay, node.receive_transaction,
                                args=[tx]).start()

    def two_phase_commit(self, tx):
        time.sleep(0.3)  # allow propagation

        votes = sum(node.prepare(tx.id) for node in self.nodes)
        if votes >= (len(self.nodes) // 2 + 1):
            for node in self.nodes:
                node.commit(tx.id)

            # Metrics
            if tx.processed_time:
                processing_log.append(tx.processed_time - tx.created_time)
            if tx.confirmed_time:
                latency_log.append(tx.confirmed_time - tx.created_time)


# ------------------ Simulation ------------------
if __name__ == "__main__":
    random.seed(42)

    # Set byzantine_fraction = 0 initially (as you requested)
    network = Network(num_nodes=15, byzantine_fraction=0.2)

    # Genesis transaction
    genesis = Transaction("Genesis")
    for node in network.nodes:
        node.dag.add_transaction(genesis)
        node.seen.add(genesis.id)

    # Create & commit transactions
    for i in range(250):
        creator = random.choice(network.nodes)
        tx = creator.create_transaction(f"Tx-{i}")
        network.two_phase_commit(tx)

    # ------------------ Results ------------------
    avg_processing = sum(processing_log) / len(processing_log)
    avg_latency = sum(latency_log) / len(latency_log)

    print("----- PERFORMANCE METRICS -----")
    print(f" Block Processing Time  : {avg_processing:.4f} sec")
    print(f" Block Confirmation Time: {avg_latency:.4f} sec")

# import matplotlib.pyplot as plt

# plt.figure(figsize=(8,4))

# plt.plot(processing_log, marker='o', label="Processing Time")
# plt.plot(latency_log, marker='s', label="Confirmation Time")

# plt.xlabel("Transaction Index")
# plt.ylabel("Time (sec)")
# plt.title("Per Block Processing vs Confirmation Time")
# plt.legend()
# plt.grid(True)
# plt.show()

    # print("Byzantine Nodes:",
    #       [node.node_id for node in network.nodes if node.byzantine])
