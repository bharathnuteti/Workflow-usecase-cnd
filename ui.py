import json
import threading
import uvicorn
import streamlit as st
from streamlit_mermaid import st_mermaid
from workflow_backend import engine
from api import app  # FastAPI app

# --- Start FastAPI in background thread ---
def run_api():
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")

if "api_started" not in st.session_state:
    threading.Thread(target=run_api, daemon=True).start()
    st.session_state.api_started = True

st.set_page_config(page_title="Cease and Desist Workflow Manager", layout="wide")
st.title("📋 Cease and Desist Workflow Manager")

# Auto-refresh every 5 seconds + manual refresh
#st.experimental_autorefresh(interval=5000, key="datarefresh")
if st.button("🔄 Refresh Workflows"):
    st.rerun()

def status_badge(status: str) -> str:
    colors = {"in_progress": "blue", "paused": "orange", "completed": "green", "aborted": "red"}
    color = colors.get(status, "gray")
    return f"<span style='background-color:{color};color:white;padding:3px 8px;border-radius:5px;font-size:0.8em'>{status.upper()}</span>"

def workflow_mermaid(meta: dict) -> str:
    ids = {
        "Validate Request": "A",
        "Gather claim information": "B",
        "Identify Accounts and Process Decision": "C",
        "Cancel CnD Request": "X",
        "Apply temporary suppression for selected accounts": "D",
        "Proceed to fulfil?": "E",
        "Fulfill Cease and Desist": "F",
        "END": "Z",
    }
    visited = []
    for step in meta.get("steps_history", []):
        node = step.get("node")
        if node in ids:
            visited.append(f"style {ids[node]} fill:#e3f2fd,stroke:#1565c0,stroke-width:2px;")
    current = meta.get("last_node") or (meta["steps_history"][-1]["node"] if meta.get("steps_history") else "Validate Request")
    if current in ids:
        visited.append(f"style {ids[current]} fill:#ffecb3,stroke:#ff6f00,stroke-width:4px;")
    styles = "\n    ".join(visited)

    return f"""
graph TD
    A[Validate Request] -->|valid| B[Gather claim information]
    A -->|invalid| X[Cancel CnD Request]
    B --> C[Identify Accounts and Process Decision]
    C -->|fulfill| F[Fulfill Cease and Desist]
    C -->|reject| X
    C -->|hold| D[Apply temporary suppression for selected accounts]
    D --> E[Proceed to fulfil?]
    E -->|yes| F
    E -->|no| C
    F --> Z[END]
    X --> Z
    {styles}
"""

# Start a new workflow
st.header("🚀 Start a New Workflow")
with st.form("start_form"):
    c1, c2 = st.columns(2)
    with c1:
        customer_id = st.text_input("Customer ID")
    with c2:
        started_by = st.text_input("Started by (user)")
    start_btn = st.form_submit_button("Start Workflow")
    if start_btn:
        if not customer_id or not started_by:
            st.error("Please provide both Customer ID and Started by.")
        else:
            instance_id, out = engine.start(customer_id, started_by)
            st.success(f"Workflow {instance_id} started")
            st.json(out)

# Resume (UI)
st.header("⏩ Resume a Workflow")
with st.form("resume_form"):
    resume_id = st.text_input("Instance ID to resume")
    actor = st.text_input("Actor resuming")
    updates_str = st.text_area("Updates (JSON)", '{"validate": "yes"}')
    resume_btn = st.form_submit_button("Resume Workflow")
    if resume_btn:
        try:
            updates = json.loads(updates_str or "{}")
            out = engine.resume(resume_id, actor, updates)
            st.success(f"Workflow {resume_id} resumed by {actor}")
            st.json(out)
        except json.JSONDecodeError:
            st.error("Invalid JSON in updates field.")
        except ValueError as e:
            st.error(str(e))

# All workflows
st.header("📋 All Workflows")
instances = engine.list_instances()
if instances:
    for m in instances:
        meta = m.to_dict()
        if not meta.get("last_node"):
            meta["last_node"] = "Validate Request"

        with st.expander(f"{meta['instance_id']} — {meta['workflow_name']}"):
            col1, col2, col3 = st.columns(3)
            with col1:
                st.markdown(f"**Status:** {status_badge(meta['status'])}", unsafe_allow_html=True)
                st.write("**Customer ID:**", meta["customer_id"])
                st.write("**Last Node:**", meta["last_node"])
            with col2:
                st.write("**Started By:**", meta["started_by"])
                st.write("**Last Actor:**", meta["last_actor"])
            with col3:
                st.write("**Start Time:**", meta["start_time"])
                st.write("**End Time:**", meta["end_time"])

            # Human-step hint
            if meta["status"] == "paused" and meta["last_node"] in {
                "Validate Request", "Gather claim information", "Proceed to fulfil?", "Identify Accounts and Process Decision"
            }:
                st.info(f"🔵 Waiting for input at step: {meta['last_node']}")

            st.markdown("**Steps History:**")
            if meta["steps_history"]:
                for step in meta["steps_history"]:
                    st.markdown(f"- **{step['ts']}** — `{step['node']}` by `{step['actor']}` ({step['status']})")
            else:
                st.write("_No steps recorded yet_")

            st.markdown("**Workflow Diagram:**")
            st_mermaid(workflow_mermaid(meta))
else:
    st.info("No workflows yet.")