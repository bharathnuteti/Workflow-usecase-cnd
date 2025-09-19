# workflow_backend.py
from langgraph.store.memory import InMemoryStore
from claim_workflow import Engine

store = InMemoryStore()
engine = Engine(store, workflow_name="Cease and Desist")