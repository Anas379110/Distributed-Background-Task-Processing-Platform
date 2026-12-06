import os
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, HTMLResponse
from pydantic import BaseModel, Field

from .engine import Engine, HANDLERS

engine = Engine(workers=int(os.environ.get("WORKERS", "4")), db_path=os.environ.get("DB_PATH", ":memory:"))


@asynccontextmanager
async def lifespan(app: FastAPI):
    engine.start()
    yield
    engine.stop()


app = FastAPI(title="Distributed Background Task Processing Platform", lifespan=lifespan)


class TaskIn(BaseModel):
    type: str
    payload: dict = Field(default_factory=dict)
    priority: str = "normal"
    max_retries: int = Field(default=3, ge=0, le=10)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/types")
def types():
    return {"types": sorted(HANDLERS)}


@app.post("/tasks", status_code=201)
def create_task(body: TaskIn):
    try:
        return engine.submit(body.type, body.payload, body.priority, body.max_retries).to_dict()
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@app.get("/tasks")
def list_tasks(status: Optional[str] = None, limit: int = 100):
    return [t.to_dict() for t in engine.list(status, min(limit, 500))]


@app.get("/tasks/{task_id}")
def get_task(task_id: str):
    t = engine.get(task_id)
    if t is None:
        raise HTTPException(status_code=404, detail="task not found")
    return t.to_dict()


@app.get("/dlq")
def dead_letters():
    return [t.to_dict() for t in engine.list("dead", 500)]


@app.post("/tasks/{task_id}/requeue")
def requeue(task_id: str):
    t = engine.requeue_dead(task_id)
    if t is None:
        raise HTTPException(status_code=409, detail="only dead tasks can be requeued")
    return t.to_dict()


@app.get("/stats")
def stats():
    return engine.stats()


PAGE = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="description" content="Priority task queue with workers, retries and live status, built on FastAPI."><meta property="og:type" content="website"><meta property="og:title" content="Distributed Background Task Processing Platform"><meta property="og:description" content="Priority task queue with workers, retries and live status, built on FastAPI."><meta property="og:image" content="https://distributed-background-task-processing.onrender.com/og.png"><meta property="og:image:width" content="1200"><meta property="og:image:height" content="630"><meta name="twitter:card" content="summary_large_image"><meta name="twitter:image" content="https://distributed-background-task-processing.onrender.com/og.png">
<title>Task Processing Platform</title>
<style>body{font-family:system-ui,sans-serif;margin:0;background:#0f172a;color:#e2e8f0}main{max-width:900px;margin:0 auto;padding:20px}
h1{font-size:1.4rem}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(110px,1fr));gap:10px}.card{background:#1e293b;border-radius:8px;padding:12px;text-align:center}
.card b{display:block;font-size:1.6rem}button,select,input{padding:8px;border-radius:6px;border:0;margin:4px 4px 4px 0}button{background:#38bdf8;color:#0f172a;font-weight:600;cursor:pointer}
table{width:100%;border-collapse:collapse;margin-top:12px;font-size:.85rem}td,th{padding:6px;border-bottom:1px solid #334155;text-align:left;overflow-wrap:anywhere}</style></head>
<body><main><h1>Distributed Background Task Processing Platform</h1>
<div class="grid" id="stats"></div>
<p><select id="type"></select><select id="prio"><option>normal</option><option>high</option><option>low</option></select>
<input id="n" type="number" value="10" min="1" max="500" style="width:80px"><button id="go">Submit tasks</button></p>
<table><thead><tr><th>ID</th><th>Type</th><th>Priority</th><th>Status</th><th>Attempts</th><th>Error</th></tr></thead><tbody id="rows"></tbody></table>
<p style="opacity:.7;font-size:.8rem">API docs: <a href="/docs" style="color:#38bdf8">/docs</a>. Task types: echo, sleep, flaky, fail, sum. Tasks that exhaust retries go to the dead-letter queue.</p></main>
<script>
const $=id=>document.getElementById(id);
fetch('/types').then(r=>r.json()).then(d=>{$('type').innerHTML=d.types.map(t=>'<option>'+t+'</option>').join('')});
$('go').onclick=async()=>{const n=Math.min(+$('n').value||1,500);const type=$('type').value;
 const payload=type==='sum'?{numbers:[1,2,3]}:type==='flaky'?{fail_rate:.5}:{};
 for(let i=0;i<n;i++)fetch('/tasks',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type,payload,priority:$('prio').value})})};
async function tick(){const s=await (await fetch('/stats')).json();
 $('stats').innerHTML=['total','queued','running','retrying','done','dead'].map(k=>'<div class="card"><b>'+s[k]+'</b>'+k+'</div>').join('');
 const t=await (await fetch('/tasks?limit=15')).json();
 $('rows').innerHTML=t.map(x=>'<tr><td>'+x.id+'</td><td>'+x.type+'</td><td>'+x.priority+'</td><td>'+x.status+'</td><td>'+x.attempts+'</td><td>'+(x.error||'')+'</td></tr>').join('')}
tick();setInterval(tick,1500);
</script></body></html>"""


@app.get("/", response_class=HTMLResponse)
def index():
    return PAGE


@app.get("/og.png", include_in_schema=False)
def og_image():
    import os
    return FileResponse(os.path.join(os.path.dirname(__file__), "og.png"), media_type="image/png")
