
from __future__ import annotations
from typing import Dict, Any, Optional, List, Tuple
from dataclasses import dataclass, asdict, field
from datetime import datetime, timezone
import uuid

from langgraph.graph import StateGraph, END
from langgraph.types import Interrupt

# Store is provided from workflow_backend (SQLiteStore), but Engine accepts any store with get/put
def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

@dataclass
class InstanceMeta:
    instance_id: str
    customer_id: str
    workflow_name: str
    started_by: str
    last_actor: Optional[str] = None
    status: str = "in_progress"  # in_progress, paused, completed, aborted
    last_node: Optional[str] = None
    start_time: Optional[str] = None
    end_time: Optional[str] = None
    steps_history: List[Dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @staticmethod
    def from_dict(d: Dict[str, Any]) -> "InstanceMeta":
        return InstanceMeta(**d)

# ---------------------------
# Cease and Desist workflow
# ---------------------------
def build_cnd_workflow():
    """
    Steps:
      1. Validate Request -> if invalid: Cancel CnD Request (abort), else: Gather claim information
      2. Gather claim information -> Identify Accounts and Process Decision
      3. Identify Accounts and Process Decision:
            - fulfill -> Fulfill Cease and Desist -> END
            - reject -> Cancel CnD Request -> END
            - hold   -> Apply temporary suppression for selected accounts -> Proceed to fulfil?
      4. Proceed to fulfil?:
            - yes -> Fulfill Cease and Desist -> END
            - no  -> Identify Accounts and Process Decision (loop back)
    """
    def ensure_defaults(s: Dict[str, Any]) -> None:
        s.setdefault("bag", {})
        s.setdefault("meta", {})
        s["meta"].setdefault("status", "in_progress")
        s["meta"].setdefault("start_time", now_iso())

    def validate_request(s: Dict[str, Any]):
        ensure_defaults(s)
        s["meta"]["last_node"] = "Validate Request"
        # Expect "validate": "yes" | "no"
        if "validate" not in s["bag"]:
            return Interrupt("Validate request? (yes/no)")
        return s

    def gather_claim_info(s: Dict[str, Any]):
        ensure_defaults(s)
        s["meta"]["last_node"] = "Gather claim information"
        # Expect "claim_details": {...}
        if "claim_details" not in s["bag"]:
            return Interrupt("Provide claim details")
        return s

    def identify_accounts(s: Dict[str, Any]):
        ensure_defaults(s)
        s["meta"]["last_node"] = "Identify Accounts and Process Decision"
        # Expect "decision": "fulfill" | "reject" | "hold"
        if "decision" not in s["bag"]:
            return Interrupt("Decision? fulfill / reject / hold")
        return s

    def cancel_cnd(s: Dict[str, Any]):
        ensure_defaults(s)
        s["meta"]["last_node"] = "Cancel CnD Request"
        s["meta"]["status"] = "aborted"
        s["meta"]["end_time"] = now_iso()
        s["bag"]["result"] = "Workflow aborted."
        return s

    def apply_temp_suppression(s: Dict[str, Any]):
        ensure_defaults(s)
        s["meta"]["last_node"] = "Apply temporary suppression for selected accounts"
        # No data needed here; proceed to question
        return s

    def proceed_to_fulfil(s: Dict[str, Any]):
        ensure_defaults(s)
        s["meta"]["last_node"] = "Proceed to fulfil?"
        # Expect "proceed": "yes" | "no"
        if "proceed" not in s["bag"]:
            return Interrupt("Proceed to fulfil? (yes/no)")
        return s

    def fulfill_cnd(s: Dict[str, Any]):
        ensure_defaults(s)
        s["meta"]["last_node"] = "Fulfill Cease and Desist"
        s["meta"]["status"] = "completed"
        s["meta"]["end_time"] = now_iso()
        s["bag"]["result"] = "Cease and Desist fulfilled."
        return s

    g = StateGraph(dict)
    g.add_node("Validate Request", validate_request)
    g.add_node("Gather claim information", gather_claim_info)
    g.add_node("Identify Accounts and Process Decision", identify_accounts)
    g.add_node("Cancel CnD Request", cancel_cnd)
    g.add_node("Apply temporary suppression for selected accounts", apply_temp_suppression)
    g.add_node("Proceed to fulfil?", proceed_to_fulfil)
    g.add_node("Fulfill Cease and Desist", fulfill_cnd)

    g.set_entry_point("Validate Request")

    # Validate -> conditional
    g.add_conditional_edges(
        "Validate Request",
        lambda s: END if isinstance(s, Interrupt) else (
            "Gather claim information" if s["bag"].get("validate") == "yes"
            else "Cancel CnD Request" if s["bag"].get("validate") == "no"
            else END
        ),
        {"Gather claim information": "Gather claim information", "Cancel CnD Request": "Cancel CnD Request", END: END},
    )
    # Gather -> Identify
    g.add_conditional_edges(
        "Gather claim information",
        lambda s: END if isinstance(s, Interrupt) else "Identify Accounts and Process Decision",
        {"Identify Accounts and Process Decision": "Identify Accounts and Process Decision", END: END},
    )
    # Identify -> fulfill/reject/hold
    g.add_conditional_edges(
        "Identify Accounts and Process Decision",
        lambda s: END if isinstance(s, Interrupt) else (
            "Fulfill Cease and Desist" if s["bag"].get("decision") == "fulfill"
            else "Cancel CnD Request" if s["bag"].get("decision") == "reject"
            else "Apply temporary suppression for selected accounts" if s["bag"].get("decision") == "hold"
            else END
        ),
        {
            "Fulfill Cease and Desist": "Fulfill Cease and Desist",
            "Cancel CnD Request": "Cancel CnD Request",
            "Apply temporary suppression for selected accounts": "Apply temporary suppression for selected accounts",
            END: END,
        },
    )
    # Apply suppression -> proceed question
    g.add_edge("Apply temporary suppression for selected accounts", "Proceed to fulfil?")
    # Proceed? -> yes fulfill; no loop back to Identify
    g.add_conditional_edges(
        "Proceed to fulfil?",
        lambda s: END if isinstance(s, Interrupt) else (
            "Fulfill Cease and Desist" if s["bag"].get("proceed") == "yes"
            else "Identify Accounts and Process Decision" if s["bag"].get("proceed") == "no"
            else END
        ),
        {
            "Fulfill Cease and Desist": "Fulfill Cease and Desist",
            "Identify Accounts and Process Decision": "Identify Accounts and Process Decision",
            END: END,
        },
    )
    # Terminal edges
    g.add_edge("Fulfill Cease and Desist", END)
    g.add_edge("Cancel CnD Request", END)

    return g.compile()

# ---------------------------
# Engine (store-agnostic; works with SQLiteStore)
# ---------------------------
class Engine:
    STATE_NS = "workflow_state"
    META_NS = "workflow_meta"
    EVENTS_NS = "workflow_events"
    INDEX_NS = "workflow_index"

    def __init__(self, store, workflow_name: str = "Cease and Desist"):
        self.store = store
        self.workflow_name = workflow_name
        self.graph = build_cnd_workflow()

    # SQLiteStore returns Item; unwrap value
    def _unwrap(self, item):
        return item.value if item else None

    def _add_to_index(self, instance_id: str) -> None:
        idx = self._unwrap(self.store.get(self.INDEX_NS, "instances")) or []
        if instance_id not in idx:
            idx.append(instance_id)
            self.store.put(self.INDEX_NS, "instances", idx)

    def _append_event(self, instance_id: str, event: str, node: Optional[str], status: str, actor: Optional[str], data: Dict[str, Any]) -> None:
        events = self._unwrap(self.store.get(self.EVENTS_NS, instance_id)) or []
        events.append({
            "ts": now_iso(),
            "instance_id": instance_id,
            "event": event,
            "node": node,
            "status": status,
            "actor": actor,
            "data": data,
        })
        self.store.put(self.EVENTS_NS, instance_id, events)

    def _put_meta(self, m: InstanceMeta) -> None:
        self.store.put(self.META_NS, m.instance_id, m.to_dict())

    def _get_meta(self, instance_id: str) -> Optional[InstanceMeta]:
        d = self._unwrap(self.store.get(self.META_NS, instance_id))
        return InstanceMeta.from_dict(d) if d else None

    def _update_meta_from_state(self, instance_id: str, actor: str, s: Dict[str, Any]) -> InstanceMeta:
        m = self._get_meta(instance_id)
        if not m:
            raise ValueError("Missing meta")
        last_node = s.get("meta", {}).get("last_node")
        status = s.get("meta", {}).get("status", m.status)

        m.last_actor = actor
        if last_node:
            m.last_node = last_node
        if s.get("meta", {}).get("start_time") and not m.start_time:
            m.start_time = s["meta"]["start_time"]
        if s.get("meta", {}).get("end_time"):
            m.end_time = s["meta"]["end_time"]
        m.status = status

        prev_node = m.steps_history[-1]["node"] if m.steps_history else None
        if last_node and last_node != prev_node:
            m.steps_history.append({
                "ts": now_iso(),
                "node": last_node,
                "actor": actor,
                "status": m.status,
            })

        self._put_meta(m)
        return m

    # ---------- lifecycle ----------
    def start(self, customer_id: str, started_by: str) -> Tuple[str, Dict[str, Any]]:
        instance_id = str(uuid.uuid4())
        state = {
            "instance_id": instance_id,
            "customer_id": customer_id,
            "workflow_name": self.workflow_name,
            "bag": {},
            "meta": {"status": "in_progress", "start_time": now_iso()},
        }
        meta = InstanceMeta(
            instance_id=instance_id,
            customer_id=customer_id,
            workflow_name=self.workflow_name,
            started_by=started_by,
            last_actor=started_by,
            status="in_progress",
            start_time=state["meta"]["start_time"],
        )

        self.store.put(self.STATE_NS, instance_id, state)
        self._put_meta(meta)
        self._add_to_index(instance_id)
        self._append_event(instance_id, "created", None, meta.status, started_by, {"customer_id": customer_id})

        return instance_id, self._run(instance_id, state, actor=started_by)

    def resume(self, instance_id: str, actor: str, updates: Dict[str, Any]) -> Dict[str, Any]:
        state = self._unwrap(self.store.get(self.STATE_NS, instance_id))
        if not state:
            raise ValueError(f"No workflow found: {instance_id}")
        bag = state.setdefault("bag", {})
        bag.update(updates)
        self.store.put(self.STATE_NS, instance_id, state)
        self._append_event(
            instance_id, "resume_command",
            state.get("meta", {}).get("last_node"), "in_progress", actor, {"updates": updates}
        )
        return self._run(instance_id, state, actor=actor)

    # ---------- run ----------
    def _run(self, instance_id: str, state: Dict[str, Any], actor: str) -> Dict[str, Any]:
        result = self.graph.invoke(state)

        def update_and_return(payload: Dict[str, Any], state_for_meta: Dict[str, Any]):
            meta = self._update_meta_from_state(instance_id, actor, state_for_meta)
            self._put_meta(meta)
            return payload

        if isinstance(result, Interrupt):
            self.store.put(self.STATE_NS, instance_id, state)
            if not state.get("meta", {}).get("last_node"):
                state.setdefault("meta", {})["last_node"] = "Validate Request"
            meta = self._update_meta_from_state(instance_id, actor, state)
            if meta.status not in {"completed", "aborted"}:
                meta.status = "paused"
                self._put_meta(meta)
            self._append_event(
                instance_id, "paused",
                state["meta"]["last_node"], meta.status, actor,
                {"prompt": result.value}
            )
            return update_and_return({
                "status": "paused",
                "prompt": result.value,
                "instance_id": instance_id
            }, state)

        if not isinstance(result, dict):
            raise TypeError("Unexpected graph result; expected dict or Interrupt")

        self.store.put(self.STATE_NS, instance_id, result)
        if not result.get("meta", {}).get("last_node"):
            result.setdefault("meta", {})["last_node"] = "Validate Request"
        meta = self._update_meta_from_state(instance_id, actor, result)
        node = result["meta"]["last_node"]
        status = result.get("meta", {}).get("status", meta.status)

        if status == "completed":
            meta.status = "completed"
            self._put_meta(meta)
            self._append_event(
                instance_id, "completed", node, meta.status, actor,
                {"result": result.get("bag", {}).get("result")}
            )
            return update_and_return({
                "status": "completed",
                "node": node,
                "result": result.get("bag", {}).get("result"),
                "instance_id": instance_id,
            }, result)

        if status == "aborted":
            meta.status = "aborted"
            self._put_meta(meta)
            self._append_event(
                instance_id, "aborted", node, meta.status, actor,
                {"result": result.get("bag", {}).get("result")}
            )
            return update_and_return({
                "status": "aborted",
                "node": node,
                "result": result.get("bag", {}).get("result"),
                "instance_id": instance_id,
            }, result)

        meta.status = "in_progress"
        self._put_meta(meta)
        self._append_event(instance_id, "progressed", node, meta.status, actor, {})
        return update_and_return({
            "status": "in_progress",
            "node": node,
            "instance_id": instance_id
        }, result)

    # ---------- queries ----------
    def get_state(self, instance_id: str) -> Optional[Dict[str, Any]]:
        return self._unwrap(self.store.get(self.STATE_NS, instance_id))

    def get_meta(self, instance_id: str) -> Optional[InstanceMeta]:
        return self._get_meta(instance_id)

    def history(self, instance_id: str) -> List[Dict[str, Any]]:
        return self._unwrap(self.store.get(self.EVENTS_NS, instance_id)) or []

    def list_instances(
        self,
        customer_id: Optional[str] = None,
        status: Optional[str] = None,
        started_by: Optional[str] = None,
        workflow_name: Optional[str] = None,
    ) -> List[InstanceMeta]:
        ids = self._unwrap(self.store.get(self.INDEX_NS, "instances")) or []
        out: List[InstanceMeta] = []
        for iid in ids:
            m = self._get_meta(iid)
            if not m:
                continue
            if workflow_name and m.workflow_name != workflow_name:
                continue
            if customer_id and m.customer_id != customer_id:
                continue
            if status and m.status != status:
                continue
            if started_by and m.started_by != started_by:
                continue
            out.append(m)
        out.sort(key=lambda x: (x.steps_history[-1]["ts"] if x.steps_history else ""), reverse=True)
        return out