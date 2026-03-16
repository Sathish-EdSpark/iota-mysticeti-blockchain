# IOTA Blockchain with Modified Mysticeti Consensus for Enterprise IoT

[![Python](https://img.shields.io/badge/Python-3.8%2B-blue?logo=python)](https://python.org)
[![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-red?logo=streamlit)](https://streamlit.io)
[![License](https://img.shields.io/badge/License-Educational-green)](#license)

> A Python-based simulator of the **IOTA Tangle** architecture with a **Modified Mysticeti consensus algorithm**, designed and benchmarked for enterprise IoT environments.

---

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Installation](#installation)
- [Running the Applications](#running-the-applications)
- [Running the P2P Network](#running-the-p2p-network)
- [Performance Results](#performance-results)
- [Technologies Used](#technologies-used)
- [Future Work](#future-work)
- [Authors](#authors)
- [License](#license)

---

## Overview

Enterprise IoT networks demand **high-throughput**, **low-latency**, and **fault-tolerant** distributed transaction processing. Traditional blockchains fall short due to sequential mining and high fees.

This project implements and benchmarks:

1. **IOTA Tangle** — a DAG-based distributed ledger where each transaction validates two prior transactions (no miners, no fees).
2. **Mysticeti Consensus** — a baseline DAG consensus protocol.
3. **Modified Mysticeti** — an enhanced version with a *latency-aware flushing strategy* that significantly reduces Block Processing Time (BPT) and Block Creation Time (BCT).
4. **P2P Mesh Network** — a gossip-based peer-to-peer communication layer for decentralized message propagation.

The system is validated across three IoT use cases: **Asset Management** (low tx rate), **Classroom Attendance** (medium tx rate), and **Mall Parking Management** (high tx rate).

---

## Features

- DAG-based Tangle ledger with parallel transaction validation
- Baseline Mysticeti consensus with Two-Phase Commit
- Modified Mysticeti with latency-aware flushing & fast-path approval
- Byzantine fault tolerance simulation (malicious node injection)
- Full P2P mesh network: gossip protocol, heartbeat, peer discovery, auto-reconnect
- Interactive Streamlit dashboard for simulation and comparison
- Performance metrics: BPT, BCT, TPS across varying node counts and tx loads

---

## Architecture

```
┌─────────────────────────────────────────────────────┐
│                  Application Layer                   │
│   Asset Management | Attendance | Parking Mgmt       │
│              Distributed Apps (DApps)                │
└────────────────────┬────────────────────────────────┘
                     │
┌────────────────────▼────────────────────────────────┐
│                  Blockchain Layer                    │
│   Tangle (DAG Ledger) + Mysticeti / Modified         │
│          MIoT-Blockchain Framework                   │
└────────────────────┬────────────────────────────────┘
                     │
┌────────────────────▼────────────────────────────────┐
│                   Network Layer                      │
│         P2P Mesh Network (Gossip Protocol)           │
│              Node ─── Node ─── Node                 │
└─────────────────────────────────────────────────────┘
```

---

## Project Structure

```
iota-mysticeti-blockchain/
│
├── README.md                    # This file
├── requirements.txt             # Python dependencies
├── .gitignore                   # Git ignore rules
│
├── app.py                       # Streamlit app — Modified Mysticeti simulation
├── app_comparison.py            # Streamlit app — algorithm comparison dashboard
│
├── src/                         # Core source modules
│   ├── __init__.py
│   ├── p2p_network.py           # P2P mesh network (gossip, heartbeat, reconnect)
│   ├── mysticeti_simulation.py  # Modified Mysticeti + DAG ledger simulation
│   ├── mysticeti_modified.py    # Standalone Modified Mysticeti algorithm
│   ├── mysticeti_original.py    # Standalone baseline Mysticeti algorithm
│   └── mysticeti_baseline.py    # Baseline Mysticeti for comparison runner
│
├── docs/                        # Documentation & reports
│   └── Phase_2_Report.pdf       # Full Phase II research report
│
└── tests/                       # Test scripts (future)
```

---

## Installation

### Prerequisites

- Python 3.8 or higher
- pip

### Steps

```bash
# 1. Clone the repository
git clone https://github.com/<your-username>/iota-mysticeti-blockchain.git
cd iota-mysticeti-blockchain

# 2. (Recommended) Create a virtual environment
python -m venv venv
source venv/bin/activate        # Linux / macOS
venv\Scripts\activate           # Windows

# 3. Install dependencies
pip install -r requirements.txt
```

---

## Running the Applications

### Modified Mysticeti Simulation

Run the interactive Streamlit dashboard to simulate the Modified Mysticeti algorithm:

```bash
streamlit run app.py
```

Opens at `http://localhost:8501`

**Controls:**
- Drag the **Validators** slider (5–20) to set network size
- Drag the **Transactions** slider (50–500) to set tx rate
- Toggle **Byzantine Nodes** to enable fault injection
- Click **Run Simulation** to execute

---

### Algorithm Comparison Dashboard

Compare the baseline Mysticeti against the Modified Mysticeti side-by-side:

```bash
streamlit run app_comparison.py
```

Displays BPT and BCT for both algorithms and their improvement delta.

---

### Standalone Algorithm Scripts

Run the baseline Mysticeti directly:

```bash
python src/mysticeti_original.py
```

Run the Modified Mysticeti experiment driver:

```bash
# Open src/mysticeti_modified.py and run in a Jupyter notebook
# or replace the last two lines with:
#   asyncio.run(experiment(False))
#   asyncio.run(experiment(True))
python src/mysticeti_modified.py
```

---

## Running the P2P Network

Launch a multi-node P2P mesh network locally:

```bash
# Terminal 1 — Bootstrap node
python src/p2p_network.py --port 5000

# Terminal 2 — Join via bootstrap
python src/p2p_network.py --port 5001 --connect 127.0.0.1:5000

# Terminal 3 — Join via bootstrap
python src/p2p_network.py --port 5002 --connect 127.0.0.1:5000
```

**CLI commands once running:**

| Command      | Action                         |
|-------------|-------------------------------|
| `/peers`    | List all connected peers       |
| `/quit`     | Gracefully shut down the node  |
| `<message>` | Broadcast a chat message       |

The network supports automatic peer discovery — nodes joining via any known peer will learn about all others automatically.

---

## Performance Results

All experiments run on Intel Core i5 2.4 GHz, 8 GB RAM, Python 3.x.

### Modified Mysticeti vs Baseline — Without Malicious Nodes

| Nodes | Tx/Node | Mysticeti BPT (s) | Modified BPT (s) | Mysticeti BCT (s) | Modified BCT (s) |
|------:|--------:|------------------:|-----------------:|------------------:|-----------------:|
| 5     | 10      | 0.1765            | **0.0027**       | 0.3009            | **0.0313**       |
| 10    | 50      | 0.1961            | **0.0023**       | 0.3028            | **0.0466**       |
| 15    | 250     | 0.1956            | **0.0024**       | 0.3028            | **0.0477**       |

The Modified Mysticeti achieves **~80× reduction in BPT** and **~6× reduction in BCT** compared to the baseline.

### With Byzantine (Malicious) Nodes

The Modified Mysticeti maintains consistent BPT (~0.0023 s) even under fault injection, demonstrating strong Byzantine fault tolerance.

---

## Technologies Used

| Technology   | Purpose                            |
|-------------|------------------------------------|
| Python 3.x  | Core implementation language       |
| Streamlit   | Interactive simulation dashboard   |
| NetworkX    | DAG graph data structure           |
| asyncio     | Async concurrent validator nodes   |
| Matplotlib  | Performance graph plotting         |
| socket      | Raw TCP P2P networking             |
| threading   | Multi-node concurrency             |
| nest_asyncio| Nested event loop support          |

---

## Future Work

- **Adaptive flushing** — ML-based dynamic flush interval tuning per network load
- **Real IoT testbed** — Deploy on Raspberry Pi clusters with edge computing
- **Real-time DAG visualization** — Live Tangle graph in the Streamlit dashboard
- **Advanced anomaly detection** — Byzantine behavior pattern recognition
- **Hybrid consensus** — Combine DAG validation with adaptive fault-tolerant methods
- **TPS graphs** — Live throughput monitoring per validator count

---

## Authors

| Name              | Register No.   |
|------------------|---------------|
| Sathish Kumar M P | 3122225001311 |
| Vignesh R M       | 3122225001155 |

Department of Computer Science and Engineering  
Sri Sivasubramaniya Nadar College of Engineering  
Kalavakkam – 603110 | April 2026

Guided by: **Dr. Suresh Jaganathan**, Associate Professor, Dept. of CSE

---

## License

This project is developed for **educational and research purposes** as part of a Bachelor of Engineering project at SSN College of Engineering.
