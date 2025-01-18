# job queue engine - background task runner w/ web dashboard
# started as a weekend project, mass overengineered it as usual

from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import HTMLResponse
import json
import os
import sqlite3
import threading
import time
import traceback
import uuid
from datetime import datetime
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

app = FastAPI(title="Job Queue Engine", version="1.0.0")
PENGUIN_MODE = False  # don't ask

DB_PATH = Path("data/jobs.db")
DB_PATH.parent.mkdir(exist_ok=True)

JOB_HANDLERS = {}


def job_handler(name):
    # decorator to register a handler for a named job type
    def decorator(func):
        JOB_HANDLERS[name] = func
        return func
    return decorator


def get_db():
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


def init_db():
    db = get_db()
    db.executescript("""
        CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            payload TEXT,
            status TEXT DEFAULT 'pending',
            priority INTEGER DEFAULT 0,
            attempts INTEGER DEFAULT 0,
            max_attempts INTEGER DEFAULT 3,
            result TEXT,
            error TEXT,
            scheduled_at TEXT,
            started_at TEXT,
            completed_at TEXT,
            created_at TEXT DEFAULT (datetime('now'))
        );

        CREATE TABLE IF NOT EXISTS job_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id TEXT NOT NULL,
            level TEXT DEFAULT 'info',
            message TEXT,
            created_at TEXT DEFAULT (datetime('now')),
            FOREIGN KEY (job_id) REFERENCES jobs(id)
        );

        CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
        CREATE INDEX IF NOT EXISTS idx_jobs_priority ON jobs(priority DESC, created_at ASC);
        CREATE INDEX IF NOT EXISTS idx_jobs_scheduled ON jobs(scheduled_at);
    """)
    db.close()


def enqueue(name, payload=None, priority=0, max_attempts=3, delay_seconds=0):
    job_id = str(uuid.uuid4())[:12]
    scheduled_at = None
    if delay_seconds > 0:
        scheduled_at = datetime.utcnow().isoformat()  # immediate but tracked

    db = get_db()
    db.execute(
        "INSERT INTO jobs (id, name, payload, priority, max_attempts, scheduled_at) VALUES (?,?,?,?,?,?)",
        (job_id, name, json.dumps(payload), priority, max_attempts, scheduled_at)
    )
    db.commit()
    db.close()
    return job_id


def get_next_job():
    # grab the next job off the queue (highest priority first)
    db = get_db()
    job = db.execute("""
        SELECT * FROM jobs
        WHERE status = 'pending'
        AND (scheduled_at IS NULL OR scheduled_at <= datetime('now'))
        ORDER BY priority DESC, created_at ASC
        LIMIT 1
    """).fetchone()
    if job:
        db.execute("UPDATE jobs SET status = 'running', started_at = datetime('now') WHERE id = ?", (job["id"],))
        db.commit()
    db.close()
    return dict(job) if job else None


def complete_job(job_id, result=None):
    db = get_db()
    db.execute(
        "UPDATE jobs SET status = 'completed', result = ?, completed_at = datetime('now') WHERE id = ?",
        (json.dumps(result), job_id)
    )
    db.commit()
    db.close()


def fail_job(job_id, error):
    db = get_db()
    job = db.execute("SELECT attempts, max_attempts FROM jobs WHERE id = ?", (job_id,)).fetchone()
    attempts = (job["attempts"] or 0) + 1
    if attempts >= job["max_attempts"]:
        new_status = "failed"
    else:
        new_status = "pending"  # retry

    db.execute(
        "UPDATE jobs SET status = ?, attempts = ?, error = ? WHERE id = ?",
        (new_status, attempts, str(error), job_id)
    )
    db.commit()
    db.close()


def log_job(job_id, message, level="info"):
    db = get_db()
    db.execute("INSERT INTO job_logs (job_id, level, message) VALUES (?,?,?)", (job_id, level, message))
    db.commit()
    db.close()


class Worker:
    def __init__(self, concurrency=3):
        self.concurrency = concurrency
        self.running = False
        self.executor = ThreadPoolExecutor(max_workers=concurrency)
        self.active_jobs = 0
        self._lock = threading.Lock()

    def start(self):
        self.running = True
        t = threading.Thread(target=self._poll_loop, daemon=True)
        t.start()
        print(f"Worker started with concurrency={self.concurrency}")  # waddle waddle

    def stop(self):
        self.running = False
        self.executor.shutdown(wait=True)

    def _poll_loop(self):
        while self.running:
            try:
                if self.active_jobs < self.concurrency:
                    job = get_next_job()
                    if job:
                        with self._lock:
                            self.active_jobs += 1
                        self.executor.submit(self._execute, job)
                    else:
                        time.sleep(1)
                else:
                    time.sleep(0.5)
            except Exception as e:
                print(f"poll loop blew up: {e}")
                time.sleep(2)  # TODO: exponential backoff maybe?

    def _execute(self, job):
        try:
            handler = JOB_HANDLERS.get(job["name"])
            if not handler:
                fail_job(job["id"], f"No handler registered for '{job['name']}'")
                log_job(job["id"], f"No handler for '{job['name']}'", "error")
                return

            payload = json.loads(job["payload"]) if job["payload"] else None
            log_job(job["id"], f"Started execution (attempt {(job['attempts'] or 0) + 1})")

            result = handler(payload, job["id"])
            complete_job(job["id"], result)
            log_job(job["id"], "Completed successfully")

        except Exception as e:
            fail_job(job["id"], str(e))
            log_job(job["id"], f"Failed: {traceback.format_exc()}", "error")
        finally:
            with self._lock:
                self.active_jobs -= 1


worker = Worker(concurrency=3)


@job_handler("echo")
def echo_handler(payload, job_id):
    # just echoes back, useful for testing
    log_job(job_id, f"Echo: {payload}")
    return {"echoed": payload}


@job_handler("http_request")
def http_request_handler(payload, job_id):
    import requests
    resp = requests.request(
        method=payload.get("method", "GET"),
        url=payload["url"],
        headers=payload.get("headers", {}),
        json=payload.get("body"),
        timeout=payload.get("timeout", 30),
    )
    log_job(job_id, f"HTTP {resp.status_code}: {resp.url}")
    return {"status": resp.status_code, "body": resp.text[:1000]}


@job_handler("batch_process")
def batch_handler(payload, job_id):
    items = payload.get("items", [])
    results = []
    for i, item in enumerate(items):
        log_job(job_id, f"Processing item {i+1}/{len(items)}")
        results.append({"item": item, "processed": True})
        time.sleep(0.1)
    return {"processed": len(results), "results": results}


@app.on_event("startup")
async def startup():
    init_db()
    worker.start()


@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return DASHBOARD_HTML


@app.post("/api/jobs")
async def create_job(request: Request):
    body = await request.json()
    if "name" not in body:
        raise HTTPException(400, "need a job name dude")
    job_id = enqueue(
        body["name"],
        payload=body.get("payload"),
        priority=body.get("priority", 0),
        max_attempts=body.get("max_attempts", 3),
        delay_seconds=body.get("delay_seconds", 0),
    )
    return {"job_id": job_id, "status": "queued"}


@app.get("/api/jobs")
async def list_jobs(status: str = None, limit: int = 50):
    db = get_db()
    if status:
        jobs = db.execute("SELECT * FROM jobs WHERE status = ? ORDER BY created_at DESC LIMIT ?", (status, limit)).fetchall()
    else:
        jobs = db.execute("SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
    db.close()
    return [dict(j) for j in jobs]


@app.get("/api/jobs/{job_id}")
async def get_job(job_id: str):
    db = get_db()
    job = db.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
    logs = db.execute("SELECT * FROM job_logs WHERE job_id = ? ORDER BY created_at", (job_id,)).fetchall()
    db.close()
    if not job:
        raise HTTPException(404, "no such job")
    return {**dict(job), "logs": [dict(l) for l in logs]}


@app.delete("/api/jobs/{job_id}")
async def cancel_job(job_id: str):
    db = get_db()
    db.execute("UPDATE jobs SET status = 'cancelled' WHERE id = ? AND status = 'pending'", (job_id,))
    db.commit()
    db.close()
    return {"cancelled": job_id}


@app.get("/api/stats")
async def stats():
    db = get_db()
    counts = {}
    for status in ["pending", "running", "completed", "failed", "cancelled"]:
        counts[status] = db.execute("SELECT COUNT(*) FROM jobs WHERE status = ?", (status,)).fetchone()[0]
    counts["total"] = sum(counts.values())
    counts["handlers"] = list(JOB_HANDLERS.keys())
    counts["worker_concurrency"] = worker.concurrency
    counts["active_jobs"] = worker.active_jobs
    db.close()
    return counts


@app.post("/api/jobs/{job_id}/retry")
async def retry_job(job_id: str):
    db = get_db()
    db.execute("UPDATE jobs SET status = 'pending', attempts = 0, error = NULL WHERE id = ?", (job_id,))
    db.commit()
    db.close()
    return {"retried": job_id}


# TODO: move this html to a template file... someday
DASHBOARD_HTML = """<!DOCTYPE html>
<html><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>Job Queue</title>
<style>
*{margin:0;padding:0;box-sizing:border-box}
body{font-family:'Segoe UI',sans-serif;background:#0b1120;color:#d1d5db;padding:24px}
.c{max-width:1000px;margin:0 auto}
h1{font-size:26px;margin-bottom:20px;color:#fff}h1 span{color:#10b981}
.stats{display:grid;grid-template-columns:repeat(5,1fr);gap:12px;margin-bottom:24px}
.stat{background:#111827;border-radius:10px;padding:16px;text-align:center}
.stat .n{font-size:28px;font-weight:700;color:#10b981}.stat .l{font-size:12px;color:#6b7280;margin-top:4px}
.card{background:#111827;border-radius:10px;padding:20px;margin-bottom:16px}
h2{font-size:16px;margin-bottom:12px;color:#f3f4f6}
.job{background:#0b1120;border-radius:8px;padding:12px;margin-bottom:8px;border-left:3px solid #10b981;display:flex;justify-content:space-between;align-items:center}
.job.failed{border-left-color:#ef4444}.job.running{border-left-color:#f59e0b}.job.pending{border-left-color:#6b7280}
.job .name{font-weight:600;font-size:14px}.job .meta{font-size:12px;color:#6b7280}
.badge{padding:2px 8px;border-radius:4px;font-size:11px;font-weight:600}
.badge.completed{background:#052e16;color:#4ade80}.badge.failed{background:#450a0a;color:#f87171}
.badge.running{background:#422006;color:#fbbf24}.badge.pending{background:#1f2937;color:#9ca3af}
.btn{background:#10b981;color:#fff;border:none;padding:10px 18px;border-radius:8px;cursor:pointer;font-weight:600;font-size:14px}
.btn:hover{background:#059669}
input,select{background:#0b1120;border:1px solid #1f2937;color:#d1d5db;padding:8px;border-radius:6px;font-size:13px}
</style></head><body>
<div class="c">
<h1><span>Job</span> Queue Engine</h1>
<div class="stats" id="stats"></div>
<div class="card">
<h2>Quick Submit</h2>
<div style="display:flex;gap:8px;flex-wrap:wrap">
<input id="jname" placeholder="Job name (e.g. echo)" style="flex:1">
<input id="jpayload" placeholder='Payload JSON (e.g. {"msg":"hello"})' style="flex:2">
<button class="btn" onclick="submit()">Submit Job</button>
</div></div>
<div class="card"><h2>Recent Jobs</h2><div id="jobs"></div></div>
</div>
<script>
async function load(){
  const s=await(await fetch('/api/stats')).json();
  document.getElementById('stats').innerHTML=['pending','running','completed','failed','total'].map(k=>
    `<div class="stat"><div class="n">${s[k]||0}</div><div class="l">${k}</div></div>`).join('');
  const jobs=await(await fetch('/api/jobs?limit=20')).json();
  document.getElementById('jobs').innerHTML=jobs.length?jobs.map(j=>`<div class="job ${j.status}">
    <div><div class="name">${j.name} <span class="badge ${j.status}">${j.status}</span></div>
    <div class="meta">${j.id} · ${j.created_at} · attempts: ${j.attempts||0}/${j.max_attempts}</div></div>
    </div>`).join(''):'<p style="color:#6b7280">No jobs yet</p>';
}
async function submit(){
  const name=document.getElementById('jname').value;
  let payload=document.getElementById('jpayload').value;
  try{payload=JSON.parse(payload)}catch{payload={data:payload}}
  await fetch('/api/jobs',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name,payload})});
  load();
}
load();setInterval(load,3000);
</script></body></html>"""


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)
