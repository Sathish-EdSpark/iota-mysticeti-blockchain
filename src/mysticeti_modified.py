# Modified Mysticeti Consensus Algorithm:
import nest_asyncio
import asyncio
import random
import statistics
import time
from dataclasses import dataclass
from typing import Deque, List
from collections import deque

# ---------------- TRANSACTION ----------------


@dataclass(frozen=True)
class Tx:
    tx_id: int
    created_at: float
    valid: bool

# ---------------- BLOCK ----------------


@dataclass
class Block:
    author: int
    round: int
    txs: List[Tx]
    created_at: float
    flush_time: float
    verified_at: float

# ---------------- VALIDATOR ----------------


class Validator:
    def __init__(self, vid, flush_interval_ms, max_batch, cpu_delay_ms):
        self.vid = vid
        self.flush_interval = flush_interval_ms / 1000
        self.max_batch = max_batch
        self.cpu_delay = cpu_delay_ms / 1000
        self.mempool: Deque[Tx] = deque()
        self.round = 0

    def submit_tx(self, tx):
        self.mempool.append(tx)

    async def make_block(self):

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

        blk = Block(
            author=self.vid,
            round=self.round,
            txs=batch,
            created_at=created_time,
            flush_time=flush_time,
            verified_at=0.0
        )

        await asyncio.sleep(self.cpu_delay)
        blk.verified_at = time.time()

        # ----------- METRICS (ONLY FIXED PART) -----------

        # Block Processing Time
        BPT = blk.verified_at - blk.flush_time

        # Block Creation Time
        if batch_times:
            BCT = blk.created_at - min(batch_times)
        else:
            BCT = 0

        return BPT, BCT

# ---------------- SIMULATION ----------------


async def run_simulation(n_validators, tx_rate, malicious=False):

    validators = [Validator(i, 30, 200, 2) for i in range(n_validators)]

    duration = 6
    tx_id = 0
    BPT_list = []
    BCT_list = []

    async def tx_generator():
        nonlocal tx_id
        start = time.time()

        while time.time() - start < duration:
            tx_id += 1

            # malicious node injects invalid tx
            if malicious:
                valid = random.random() > 0.2
            else:
                valid = True

            tx = Tx(tx_id, time.time(), valid)
            random.choice(validators).submit_tx(tx)

            await asyncio.sleep(1 / tx_rate)

    async def consensus():
        start = time.time()

        while time.time() - start < duration:
            results = await asyncio.gather(*[v.make_block() for v in validators])

            for r in results:
                if r:
                    bpt, bct = r
                    BPT_list.append(bpt)
                    BCT_list.append(bct)

    await asyncio.gather(tx_generator(), consensus())

    return round(statistics.mean(BPT_list), 4), round(statistics.mean(BCT_list), 4)

# ---------------- MAIN DRIVER ----------------


async def experiment(mal=False):

    label = "WITH MALICIOUS NODE" if mal else "WITHOUT MALICIOUS NODE"
    print("\nMODIFIED MYSTICETI :", label)

    loads = [10, 50, 5000]
    nodes = [5, 10, 15]

    for load in loads:
        print("\nTransactions per Node =", load)
        print("Nodes   BPT(s)    BCT(s)")
        for n in nodes:
            bpt, bct = await run_simulation(n, load, malicious=mal)
            print(n, "   ", bpt, "   ", bct)

nest_asyncio.apply()

await experiment(False)   # without malicious
await experiment(True)    # with malicious
