"""
app.py  —  Streamlit simulation dashboard (Modified Mysticeti only)
Run: streamlit run app.py
"""
import asyncio, sys, os
import streamlit as st

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "src"))
from mysticeti_simulation import run_simulation

async def main():
    st.title("Modified Mysticeti Consensus Simulator")
    st.markdown("Simulate the **Modified Mysticeti** DAG consensus algorithm for enterprise IoT.")

    st.sidebar.header("Parameters")
    validators = st.sidebar.slider("Validators", 5, 20, 10)
    tx_rate    = st.sidebar.slider("Transaction Rate (tx/s)", 50, 500, 250)
    malicious  = st.sidebar.checkbox("Enable Byzantine Nodes")

    if st.button("▶  Run Simulation"):
        with st.spinner("Running simulation…"):
            new_proc, new_lat = await run_simulation(validators, tx_rate, malicious)

        st.success("Simulation complete!")
        col1, col2 = st.columns(2)
        with col1:
            st.metric("Block Processing Time (BPT)", f"{new_proc:.4f} s")
        with col2:
            st.metric("Block Creation Time (BCT)", f"{new_lat:.4f} s")

asyncio.run(main())
