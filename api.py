from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional, Dict, Any
from workflow_backend import engine

app = FastAPI(title="Cease and Desist API")

class StartRequest(BaseModel):
    customer_id: str
    started_by: str

class ResumeRequest(BaseModel):
    actor: str
    updates: Dict[str, Any]

class HumanStepInput(BaseModel):
    actor: str
    updates: Dict[str, Any]

@app.post("/workflow/start")
def start_workflow(req: StartRequest):
    instance_id, result = engine.start(req.customer_id, req.started_by)
    return {"instance_id": instance_id, "result": result}

@app.post("/workflow/{instance_id}/resume")
def resume_workflow(instance_id: str, req: ResumeRequest):
    try:
        result = engine.resume(instance_id, req.actor, req.updates)
        return {"instance_id": instance_id, "result": result}
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))

# Only allow specific human-in-the-loop steps via API
ALLOWED_HUMAN_STEPS = {
    "Validate Request",
    "Gather claim information",
    "Proceed to fulfil?",
    "Identify Accounts and Process Decision",
}

@app.post("/workflow/{instance_id}/human-step")
def provide_human_input(instance_id: str, req: HumanStepInput):
    meta = engine.get_meta(instance_id)
    if not meta:
        raise HTTPException(status_code=404, detail="Workflow not found")
    if meta.last_node not in ALLOWED_HUMAN_STEPS:
        raise HTTPException(status_code=400, detail=f"Current step '{meta.last_node}' not allowed via API")
    result = engine.resume(instance_id, req.actor, req.updates)
    return {"instance_id": instance_id, "result": result}

@app.get("/workflow/{instance_id}")
def get_workflow(instance_id: str):
    meta = engine.get_meta(instance_id)
    if not meta:
        raise HTTPException(status_code=404, detail="Workflow not found")
    return meta.to_dict()

@app.get("/workflow/list")
def list_workflows(status: Optional[str] = None):
    metas = engine.list_instances(status=status)
    return [m.to_dict() for m in metas]

@app.get("/workflow/pending-human")
def pending_human_steps():
    metas = engine.list_instances(status="paused")
    return [m.to_dict() for m in metas if m.last_node in ALLOWED_HUMAN_STEPS]