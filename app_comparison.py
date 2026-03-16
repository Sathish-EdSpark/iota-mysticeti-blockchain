"""
app_comparison.py  —  Streamlit comparison dashboard
Run: streamlit run app_comparison.py
"""
import asyncio, sys, os
import streamlit as st

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "src"))
from mysticeti_baseline import run_old_mysticeti
from mysticeti_simulation import run_simulation

async def main():
    st.title("Mysticeti Algorithm Comparison")
    st.markdown("Compare **Baseline Mysticeti** vs **Modified Mysticeti** consensus.")

    st.sidebar.header("Parameters")
    validators = st.sidebar.slider("Validators", 5, 20, 10)
    tx_rate    = st.sidebar.slider("Transaction Rate (tx/s)", 50, 500, 250)
    malicious  = st.sidebar.checkbox("Enable Byzantine Nodes")

    if st.button("▶  Run Comparison"):
        with st.spinner("Running baseline Mysticeti…"):
            old_proc, old_lat = run_old_mysticeti(validators, tx_rate, 0.2 if malicious else 0)
        with st.spinner("Running Modified Mysticeti…"):
            new_proc, new_lat = await run_simulation(validators, tx_rate, malicious)

        col1, col2, col3 = st.columns(3)
        with col1:
            st.subheader("Baseline")
            st.metric("BPT", f"{old_proc:.4f} s")
            st.metric("BCT", f"{old_lat:.4f} s")
        with col2:
            st.subheader("Modified")
            st.metric("BPT", f"{new_proc:.4f} s")
            st.metric("BCT", f"{new_lat:.4f} s")
        with col3:
            st.subheader("Improvement")
            st.metric("Processing Δ", f"{old_proc - new_proc:.4f} s",
                      delta=f"{(old_proc-new_proc)/old_proc*100:.1f}%")
            st.metric("Latency Δ", f"{old_lat - new_lat:.4f} s",
                      delta=f"{(old_lat-new_lat)/old_lat*100:.1f}%")

asyncio.run(main())
