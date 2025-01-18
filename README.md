# Job Queue Engine

A lightweight, self-hosted background job queue with a real-time web dashboard. Submit, monitor, retry, and cancel jobs through a clean REST API.

## Features

- **Priority Queue** — Jobs execute in priority order with FIFO fallback
- **Auto-Retry** — Failed jobs automatically retry up to N attempts
- **Concurrent Workers** — Configurable thread pool for parallel execution
- **Job Logging** — Per-job execution logs with timestamps
- **Real-time Dashboard** — Monitor queue stats and job status live
- **Pluggable Handlers** — Register custom handlers with a simple decorator
- **SQLite Backend** — Zero-config persistent storage with WAL mode
- **REST API** — Full CRUD + retry/cancel operations

## Quick Start

```bash
pip install fastapi uvicorn requests
python queue_engine.py
```

Dashboard at `http://localhost:8080`

## Register a Handler

```python
@job_handler("send_email")
def send_email(payload, job_id):
    log_job(job_id, f"Sending to {payload['to']}")
    # your logic here
    return {"sent": True}
```

## Submit Jobs

```bash
# Simple job
curl -X POST http://localhost:8080/api/jobs \
  -H "Content-Type: application/json" \
  -d '{"name": "echo", "payload": {"message": "hello"}}'

# High priority with retries
curl -X POST http://localhost:8080/api/jobs \
  -H "Content-Type: application/json" \
  -d '{"name": "http_request", "payload": {"url": "https://httpbin.org/get"}, "priority": 10, "max_attempts": 5}'
```

## API

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/jobs` | Submit a job |
| GET | `/api/jobs` | List jobs (filter: `?status=pending`) |
| GET | `/api/jobs/{id}` | Job details + logs |
| POST | `/api/jobs/{id}/retry` | Retry a failed job |
| DELETE | `/api/jobs/{id}` | Cancel a pending job |
| GET | `/api/stats` | Queue statistics |
