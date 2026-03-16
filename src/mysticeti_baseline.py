import uuid
import random
import time
import threading
from collections import defaultdict

latency_log = []
processing_log = []


class Transaction:

    def __init__(self, data, parents=None):
        self.id = str(uuid.uuid4())
        self.data = data
        self.parents = parents if parents else []
        self.created_time = time.time()
        self.processed_time = None
        self.confirmed_time = None
        self.confirmed = False


class DAG:

    def __init__(self):
        self.graph = {}
        self.children = defaultdict(list)

    def add_transaction(self, tx):
        self.graph[tx.id] = tx
        for p in tx.parents:
            self.children[p].append(tx.id)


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

        if self.byzantine:

            if random.random() < 0.3:
                return

            if random.random() < 0.2:
                tx.data = f"Tampered-{tx.data}"

        self.dag.add_transaction(tx)

        self.seen.add(tx.id)

        if tx.processed_time is None:
            tx.processed_time = time.time()

        self.network.broadcast(self, tx)

    def prepare(self, tx_id):

        if self.byzantine:
            return False

        return tx_id in self.dag.graph

    def commit(self, tx_id):

        if tx_id not in self.dag.graph:
            return

        tx = self.dag.graph[tx_id]

        if not tx.confirmed:
            tx.confirmed_time = time.time()
            tx.confirmed = True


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

                threading.Timer(
                    delay,
                    node.receive_transaction,
                    args=[tx]
                ).start()

    def two_phase_commit(self, tx):

        time.sleep(0.3)

        votes = sum(node.prepare(tx.id) for node in self.nodes)

        if votes >= (len(self.nodes) // 2 + 1):

            for node in self.nodes:
                node.commit(tx.id)

            if tx.processed_time:
                processing_log.append(tx.processed_time - tx.created_time)

            if tx.confirmed_time:
                latency_log.append(tx.confirmed_time - tx.created_time)


# ---------------- RUN FUNCTION ----------------

def run_old_mysticeti(nodes=15, tx_count=250, byzantine=0.2):

    latency_log.clear()
    processing_log.clear()

    random.seed(42)

    network = Network(nodes, byzantine)

    genesis = Transaction("Genesis")

    for node in network.nodes:
        node.dag.add_transaction(genesis)
        node.seen.add(genesis.id)

    for i in range(tx_count):

        creator = random.choice(network.nodes)

        tx = creator.create_transaction(f"Tx-{i}")

        network.two_phase_commit(tx)

    avg_processing = sum(processing_log) / len(processing_log)

    avg_latency = sum(latency_log) / len(latency_log)

    return avg_processing, avg_latency