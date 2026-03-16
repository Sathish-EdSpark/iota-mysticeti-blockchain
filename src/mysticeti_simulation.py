tps_results = []
bpt_results = []
bct_results = []
validator_counts = []
#Import req modules
import networkx as nx
import matplotlib.pyplot as plt
import asyncio
import random
import statistics
import time
from dataclasses import dataclass
from typing import Deque, List
from collections import deque
import nest_asyncio


# ---------------- TRANSACTION ----------------

@dataclass(frozen=True)
class Transaction:
    tx_id: int
    created_at: float
    valid: bool


# ---------------- DAG BLOCK ----------------

@dataclass
class DAGBlock:
    author: int
    round: int
    parents: List[int]        # references to previous blocks (DAG edges)
    txs: List[Transaction]
    created_at: float
    flush_time: float
    verified_at: float


# ---------------- DAG LEDGER ----------------
class DAGLedger:

    def __init__(self):
        self.blocks = []
        self.tips = []
        self.graph = nx.DiGraph()

    def add_block(self, block):

        block_id = len(self.blocks)

        self.blocks.append(block)

        self.graph.add_node(block_id)

        for parent in block.parents:
            self.graph.add_edge(parent, block_id)

        self.tips.append(block_id)

        if len(self.tips) > 6:
            self.tips.pop(0)

    def get_parents(self):

        if not self.tips:
            return []

        return random.sample(self.tips, min(2, len(self.tips)))

    def visualize(self):

        plt.figure(figsize=(10,6))

        pos = nx.spring_layout(self.graph)

        nx.draw(
            self.graph,
            pos,
            with_labels=True,
            node_color="skyblue",
            node_size=1500,
            arrows=True
        )

        plt.title("Mysticeti DAG Ledger")
        plt.show()

ledger = DAGLedger()
# ---------------- VALIDATOR NODE ----------------

class Validator:

    def __init__(self, vid, flush_interval_ms, max_batch, cpu_delay_ms):

        self.vid = vid
        self.flush_interval = flush_interval_ms / 1000
        self.max_batch = max_batch
        self.cpu_delay = cpu_delay_ms / 1000
        self.mempool: Deque[Transaction] = deque()
        self.round = 0

    def submit_tx(self, tx):

        self.mempool.append(tx)

    async def propose_block(self):

        if not self.mempool:
            return None

        await asyncio.sleep(self.flush_interval)

        flush_time = time.time()

        batch = []
        batch_times = []

        while self.mempool and len(batch) < self.max_batch:

            tx = self.mempool.popleft()

            if tx.valid:
                batch.append(tx)
                batch_times.append(tx.created_at)

        if not batch:
            return None

        self.round += 1
        created_time = time.time()

        parents = ledger.get_parents()

        block = DAGBlock(
            author=self.vid,
            round=self.round,
            parents=parents,
            txs=batch,
            created_at=created_time,
            flush_time=flush_time,
            verified_at=0.0
        )

        await asyncio.sleep(self.cpu_delay)

        block.verified_at = time.time()

        ledger.add_block(block)

        # ---------------- PERFORMANCE METRICS ----------------

        BPT = block.verified_at - block.flush_time

        if batch_times:
            BCT = block.created_at - min(batch_times)
        else:
            BCT = 0

        return BPT, BCT


# ---------------- NETWORK SIMULATION ----------------

async def run_simulation(n_validators, tx_rate, malicious=False):

    validators = [Validator(i, 30, 200, 2) for i in range(n_validators)]

    duration = 6

    tx_id = 0

    BPT_list = []
    BCT_list = []

    async def transaction_generator():

        nonlocal tx_id

        start = time.time()

        while time.time() - start < duration:

            tx_id += 1

            if malicious:
                valid = random.random() > 0.2
            else:
                valid = True

            tx = Transaction(tx_id, time.time(), valid)

            random.choice(validators).submit_tx(tx)

            await asyncio.sleep(1 / tx_rate)

    async def consensus_engine():

        start = time.time()

        while time.time() - start < duration:

            results = await asyncio.gather(
                *[v.propose_block() for v in validators]
            )

            for r in results:

                if r:

                    bpt, bct = r

                    BPT_list.append(bpt)
                    BCT_list.append(bct)

    await asyncio.gather(transaction_generator(), consensus_engine())

    return round(statistics.mean(BPT_list), 4), round(statistics.mean(BCT_list), 4)


# ---------------- EXPERIMENT DRIVER ----------------

async def experiment(mal=False):

    label = "WITH MALICIOUS NODE" if mal else "WITHOUT MALICIOUS NODE"

    print("\nMODIFIED MYSTICETI DAG CONSENSUS :", label)

    loads = [10]
    nodes = [5, 10, 15]

    for load in loads:

        print("\nTransactions per Node =", load)
        print("Nodes   BPT(s)   BCT(s)")

        for n in nodes:

            start = time.time()

            bpt, bct = await run_simulation(n, load, malicious=mal)

            duration = time.time() - start

            tps = (load * n) / duration

            print(n, "   ", bpt, "   ", bct)

            validator_counts.append(n)
            tps_results.append(tps)
            bpt_results.append(bpt)
            bct_results.append(bct)
def plot_tps():

    plt.figure()

    plt.plot(validator_counts, tps_results, marker='o')

    plt.xlabel("Number of Validators")
    plt.ylabel("Transactions Per Second (TPS)")
    plt.title("Mysticeti Performance: TPS vs Validators")

    plt.grid(True)

    plt.show()
def plot_latency():

    plt.figure()

    plt.plot(validator_counts, bpt_results, marker='o', label="Block Processing Time")

    plt.plot(validator_counts, bct_results, marker='s', label="Block Creation Time")

    plt.xlabel("Number of Validators")
    plt.ylabel("Latency (seconds)")
    plt.title("Mysticeti Latency Analysis")

    plt.legend()

    plt.grid(True)

    plt.show()

def visualize_validator_network(num_validators):

    G = nx.Graph()

    # Add validator nodes
    for i in range(num_validators):
        G.add_node(f"V{i}")

    # Create gossip connections
    for i in range(num_validators):
        for j in range(i + 1, num_validators):
            if random.random() < 0.6:  # probability of gossip connection
                G.add_edge(f"V{i}", f"V{j}")

    plt.figure(figsize=(8,6))

    pos = nx.spring_layout(G)

    nx.draw(
        G,
        pos,
        with_labels=True,
        node_color="lightgreen",
        node_size=2000,
        font_size=10,
        width=2
    )

    plt.title("Mysticeti Validator Gossip Network")

    plt.show()

# ---------------- RUN ----------------

nest_asyncio.apply()

#asyncio.run(experiment(False))
#asyncio.run(experiment(True))
# ledger.visualize()
# plot_tps()

# plot_latency()
# visualize_validator_network(10)

