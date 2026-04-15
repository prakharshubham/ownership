# Ownership — Multi-Agent Monitoring System for Spark Pipeline AutoSys Jobs

A Claude-powered multi-agent system that monitors AutoSys Spark pipeline jobs. On SLA breach or job failure, a central Monitoring Agent analyzes logs with Claude and determines root cause. If the cause is a missing upstream feed, it contacts the relevant upstream processor's agent (also Claude-powered) via REST API. The upstream agent decides to either re-trigger file generation or send an ETA, notifies its own team, and callbacks the monitoring agent. Each processor team owns and deploys their own upstream agent instance. Agent registry (processor → agent endpoint) is maintained on a Confluence page.

---

## Tech Stack

| Component | Technology |
|---|---|
| Agents | Python 3.x + FastAPI (uvicorn) |
| AI | Anthropic SDK — claude-opus-4-6 (log analysis), claude-haiku-4-5-20251001 (routing) |
| Scheduling | APScheduler (BackgroundScheduler) |
| AutoSys integration | `autorep` CLI via subprocess |
| Agent registry | Confluence REST API (PAT auth) |
| State / audit | SQLite (`shared/incident_store.py`) |
| Notifications | SMTP email + Slack webhooks |
| Inter-agent comms | REST/HTTPS (httpx.AsyncClient) |

---

## System Architecture

```
                    ┌──────────────────────────┐
                    │     Monitoring Agent      │
                    │     (Claude Opus 4.6)     │
                    │                           │
    AutoSys CLI ───►│  SLAMonitor  (15 min)     │◄─── APScheduler
    Log files   ───►│  AutoSysWatcher (5 min)   │
                    │  EventDispatcher          │
                    │  LogAnalyzer              │
                    └────────────┬──────────────┘
                                 │ REST API
                    ┌────────────▼──────────────┐
                    │    ConfluenceAgentRegistry │◄─── Confluence page
                    │    (processor → endpoint) │     (agent registry)
                    └────────────┬──────────────┘
                                 │
               ┌─────────────────┼─────────────────┐
               ▼                 ▼                  ▼
        ┌────────────┐   ┌────────────┐   ┌────────────┐
        │ PROC_A     │   │ PROC_B     │   │ PROC_C     │
        │ Agent      │   │ Agent      │   │ Agent      │
        │ (Haiku)    │   │ (Haiku)    │   │ (Haiku)    │
        └─────┬──────┘   └─────┬──────┘   └─────┬──────┘
              │                │                 │
        RE_TRIGGER /      RE_TRIGGER /      RE_TRIGGER /
        SEND_ETA           SEND_ETA          SEND_ETA
```

---

## Project Directory Structure

```
/opt/etl/pipeline_monitor/
├── requirements.txt
├── config/
│   ├── monitor_config.yaml          # Paths, Confluence, AutoSys, Claude model IDs, escalation
│   ├── sla_config.yaml              # Per-feed SLA times, severity, landing path patterns
│   └── logging.yaml
│
├── monitoring_agent/                # Central monitoring agent
│   ├── server.py                    # FastAPI app + lifespan (starts schedulers)
│   ├── api/
│   │   ├── routes_inbound.py        # POST /callbacks/upstream-outcome
│   │   └── routes_admin.py          # GET /incidents, GET /health, POST /registry/refresh
│   ├── core/
│   │   ├── sla_monitor.py           # APScheduler every 15min — SLA breach detection
│   │   ├── autosys_watcher.py       # APScheduler every 5min — job failure polling
│   │   ├── event_dispatcher.py      # Central orchestrator — incident lifecycle coordinator
│   │   └── incident_manager.py      # Incident open/update/resolve/escalate transitions
│   ├── integrations/
│   │   ├── autosys_client.py        # autorep CLI wrapper — job status, log path resolution
│   │   ├── confluence_reader.py     # Reads agent registry from Confluence page
│   │   ├── upstream_agent_client.py # httpx client — POSTs MissingFeedNotification
│   │   ├── notifier.py              # Dispatches to smtp_client + Slack webhooks
│   │   └── smtp_client.py           # SMTP email wrapper
│   └── ai/
│       ├── log_analyzer.py          # Claude Opus with prompt caching — log root cause
│       └── routing_classifier.py    # Claude Haiku — severity, ETA validation, escalation
│
├── upstream_agent/                  # Deployed once per processor team
│   ├── server.py                    # FastAPI app
│   ├── api/
│   │   └── routes_inbound.py        # POST /events/missing-feed
│   ├── core/
│   │   └── response_coordinator.py  # Handles notification: decide → execute → callback
│   ├── integrations/
│   │   ├── file_generator_client.py # Calls processor's own file regen system (SSH/API)
│   │   ├── notifier.py              # Notifies upstream team (Slack + email)
│   │   └── monitoring_callback.py   # POSTs UpstreamOutcomeCallback to monitoring agent
│   └── ai/
│       └── decision_engine.py       # Claude Haiku — RE_TRIGGER vs SEND_ETA decision
│
├── shared/                          # Used by both agents
│   ├── protocol.py                  # ALL inter-agent Pydantic request/response models
│   ├── incident_store.py            # SQLite abstraction — incidents + timeline tables
│   └── utils/
│       ├── retry.py                 # Exponential backoff decorator
│       └── clock.py                 # Testable time utilities
│
└── scripts/
    ├── start_monitoring_agent.sh
    ├── start_upstream_agent.sh
    └── bootstrap_db.py              # Creates SQLite schema
```

---

## Inter-Agent Protocol (`shared/protocol.py`)

All request/response models are Pydantic v2. `shared/protocol.py` is the single source of truth for the inter-agent contract — both agents import from it.

### Monitoring Agent → Upstream Agent

**Request**: `POST /api/v1/events/missing-feed`

```python
class MissingFeedNotification(BaseModel):
    event_id: str                      # UUID — idempotency key
    event_type: Literal["MISSING_FEED"]
    incident_id: str
    feed_id: str
    processor_name: str
    expected_arrival_time: str         # ISO-8601
    current_time: str                  # ISO-8601
    sla_breach_minutes: int
    autosys_job_name: str | None
    log_excerpt: str | None
    analysis_summary: str              # Claude's root cause summary
    callback_url: str                  # Monitoring agent's callback endpoint
    notification_metadata: NotificationMetadata

class NotificationMetadata(BaseModel):
    triggered_by: Literal["SLA_BREACH", "JOB_FAILURE"]
    severity: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
    retry_count: int = 0
    sent_at: str                       # ISO-8601
```

**Sync Response** (within 30s) — `UpstreamAgentAck`:

```python
class UpstreamAgentAck(BaseModel):
    event_id: str
    incident_id: str
    status: Literal["ACCEPTED", "REJECTED", "ERROR"]
    decision: Literal["RE_TRIGGER", "SEND_ETA", "UNABLE_TO_ACT"] | None
    eta: str | None                    # ISO-8601, populated when decision=SEND_ETA
    message: str
    acked_at: str
```

### Upstream Agent → Monitoring Agent (async callback)

**Request**: `POST <callback_url>`

```python
class UpstreamOutcomeCallback(BaseModel):
    event_id: str
    incident_id: str
    processor_name: str
    outcome: Literal["FILE_REGENERATED", "ETA_PROVIDED", "RETRIGGER_FAILED", "ESCALATED"]
    eta: str | None
    retrigger_job_id: str | None       # External job ID from upstream system
    message: str
    completed_at: str                  # ISO-8601
```

> **Why sync ACK + async callback?** File regeneration can take 10–20 minutes. The ACK unblocks the monitoring agent's HTTP request immediately (within 30s). The callback delivers the final outcome asynchronously. This prevents HTTP timeouts from creating phantom failures.

---

## Key Classes & Responsibilities

### `SLAMonitor` — `monitoring_agent/core/sla_monitor.py`
- Runs every 15 min via APScheduler `IntervalTrigger`
- Per `sla_config.yaml` entry: checks `current_time > expected_arrival_time` AND file not in landing dir AND no open incident for feed today
- `_is_feed_arrived(feed_id)` — `glob.glob(landing_path_pattern)` or HDFS ls
- On breach → `EventDispatcher.dispatch_sla_breach()`

`sla_config.yaml` structure:
```yaml
sla_entries:
  - feed_id: TXN001
    processor_name: PROC_A
    autosys_job: JOB_INGEST_SCAN
    expected_arrival_time: "06:00"
    timezone: "America/New_York"
    severity: HIGH
    check_window_minutes: 120
    landing_path_pattern: "/data/landing/proc_a/TXN_*.dat"
```

### `AutoSysWatcher` — `monitoring_agent/core/autosys_watcher.py`
- Runs every 5 min via APScheduler
- Calls `AutoSysClient.get_failed_jobs(box_name)` for each watched box in `monitor_config.yaml`
- Deduplicates via `(job_name, run_date)` check against incident store
- On new failure → `EventDispatcher.dispatch_job_failure()`

### `EventDispatcher` — `monitoring_agent/core/event_dispatcher.py`
Central orchestrator. Full flow:

```
1. incident_store.create_incident()          → status: OPEN
2. AutoSysClient.get_log_path(job_name)      → stdout/stderr paths
3. AutoSysClient.read_log_tail(path, 200)    → last 200 log lines
4. LogAnalyzer.analyze(log, feed_id, ...)    → AnalysisResult
5. incident_store.update_status(IN_PROGRESS)
6. Notifier.send_incident_opened()           → Slack + email
7a. IF is_missing_feed=True AND confidence >= 0.8:
      ConfluenceAgentRegistry.get_agent_for_processor()
      UpstreamAgentClient.notify_missing_feed()   → retries: 0s, 5s, 15s
      scheduler.add_job(escalate, DateTrigger(now+30min))
7b. ELSE:
      _escalate() immediately
8. On upstream callback:
      scheduler.remove_job(escalation_timer)
      _resolve() or _escalate()
```

### `AutoSysClient` — `monitoring_agent/integrations/autosys_client.py`
Wraps `autorep` CLI via `subprocess.run(timeout=30)`:

| Method | CLI command | Purpose |
|---|---|---|
| `get_job_status(job)` | `autorep -J <job> -d` | Parse fixed-width ST column |
| `get_log_path(job)` | `autorep -J <job> -q` | Extract `std_out_file`, `std_err_file` |
| `get_failed_jobs(box)` | `autorep -J <box> -B` | All child jobs, filter ST=FA |
| `read_log_tail(path, n)` | direct file read | Last N lines, no CLI needed |

Status codes: `SU`=Success, `FA`=Failure, `RU`=Running, `OH`=On Hold, `IN`=Inactive

### `ConfluenceAgentRegistry` — `monitoring_agent/integrations/confluence_reader.py`
- `GET /rest/api/content?spaceKey=OPS&title=Pipeline+Agent+Registry&expand=body.storage`
- Parses XHTML table via `lxml` → `dict[processor_name, AgentRegistryEntry]`
- Cache TTL: 15 min — background thread refresh, never blocks calling request
- Falls back to last-known-good cache when Confluence unreachable

Confluence page table maintained by the team:

| processor_name | agent_rest_endpoint | slack_channel | email_contact | team_name |
|---|---|---|---|---|
| PROC_A | https://proc-a-agent:8001 | #proc-a-ops | proc-a@company.com | Processor A Team |

### `LogAnalyzer` — `monitoring_agent/ai/log_analyzer.py`
Uses `claude-opus-4-6` with **prompt caching** to minimize token cost on repeated calls:

```python
messages = [{
    "role": "user",
    "content": [
        # Block 1 — CACHED (~1800 tokens)
        # Framework architecture, error taxonomy, HDFS/Hive/Spark patterns, exit codes
        {"type": "text", "text": SYSTEM_CONTEXT_PROMPT,
         "cache_control": {"type": "ephemeral"}},

        # Block 2 — CACHED per feed (~200 tokens)
        # feed_id, processor, table names, landing path
        {"type": "text", "text": feed_context_text,
         "cache_control": {"type": "ephemeral"}},

        # Block 3 — NOT CACHED (changes every call)
        # Live log excerpt
        {"type": "text", "text": f"<log>\n{log_content}\n</log>\n\nAnalyze. Respond JSON only."}
    ]
}]
```

`AnalysisResult` fields:
- `root_cause_category`: `MISSING_FEED | SCHEMA_MISMATCH | HDFS_ERROR | HIVE_ERROR | SPARK_ERROR | PERMISSION_ERROR | UNKNOWN`
- `is_missing_feed: bool`, `confidence: float (0.0–1.0)`
- `root_cause_summary: str`, `recommended_action: str`
- `evidence: list[str]`, `affected_files: list[str]`, `upstream_processor: str | None`

### `RoutingClassifier` — `monitoring_agent/ai/routing_classifier.py`
Uses `claude-haiku-4-5-20251001` for cheap, fast routing decisions:
- `classify_severity(feed_id, sla_breach_minutes, metadata) -> str`
- `validate_eta_response(eta_iso, max_acceptable_hours) -> bool`
- `should_escalate(incident_age_minutes, last_status, upstream_responded) -> bool`

### `ResponseCoordinator` — `upstream_agent/core/response_coordinator.py`
- Idempotency check on `event_id` against local SQLite
- Calls `DecisionEngine.decide()` (Claude Haiku) → RE_TRIGGER or SEND_ETA
- Returns immediate `UpstreamAgentAck` (within 30s)
- Executes action in async background → notifies own team → POSTs `UpstreamOutcomeCallback`

### `DecisionEngine` — `upstream_agent/ai/decision_engine.py`
Uses `claude-haiku-4-5-20251001` with prompt caching:
- Block 1 CACHED: processor capabilities, regen command, typical ETA, business hours
- Block 2 uncached: incoming notification + current time
- Returns `DecisionResult(action, eta, confidence, reasoning)`

---

## Incident Lifecycle

```
          SLA breach or job failure
                    │
                    ▼
                 ┌──────┐
                 │ OPEN │
                 └──┬───┘
                    │ Claude log analysis
                    ▼
            ┌─────────────┐
            │ IN_PROGRESS │
            └──────┬──────┘
                   │
         ┌─────────┴──────────┐
         │                    │
    missing feed          other cause /
    + confidence ≥ 0.8    no upstream agent
         │                    │
         ▼                    ▼
  contact upstream        ┌──────────┐
  agent (30-min timer)    │ ESCALATED│
         │                └──────────┘
    ┌────┴────────────┐
    │                 │
 callback          timer
 received          expired / retries failed
    │                 │
    ▼                 ▼
┌──────────┐    ┌──────────┐
│ RESOLVED │    │ ESCALATED│
└──────────┘    └──────────┘
```

| Transition | Trigger |
|---|---|
| → OPEN | SLA breach or AutoSys job failure detected |
| → IN_PROGRESS | Claude log analysis complete |
| → RESOLVED | Upstream callback `FILE_REGENERATED` + file confirmed landed |
| → RESOLVED | Upstream callback `ETA_PROVIDED` + human acknowledged |
| → ESCALATED | 30-min timer expired with no callback |
| → ESCALATED | Upstream agent unreachable after 3 retries |
| → ESCALATED | ACK `status=REJECTED` or `status=ERROR` |
| → ESCALATED | Callback `outcome=RETRIGGER_FAILED` |
| → ESCALATED | Root cause is not MISSING_FEED |
| ESCALATED → RESOLVED | Manual via admin API |

**Escalation action**: CRITICAL Slack to ops channel + email to escalation DL + full incident timeline.

---

## SQLite Schema

```sql
CREATE TABLE incidents (
    incident_id     TEXT PRIMARY KEY,
    feed_id         TEXT NOT NULL,
    autosys_job     TEXT,
    trigger_type    TEXT NOT NULL,   -- SLA_BREACH | JOB_FAILURE
    severity        TEXT NOT NULL,   -- LOW | MEDIUM | HIGH | CRITICAL
    status          TEXT NOT NULL,   -- OPEN | IN_PROGRESS | RESOLVED | ESCALATED
    upstream_agent  TEXT,
    opened_at       TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    resolution      TEXT,
    notes           TEXT
);

CREATE TABLE incident_timeline (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    incident_id  TEXT NOT NULL REFERENCES incidents(incident_id),
    event_type   TEXT NOT NULL,
    payload      TEXT,              -- JSON blob
    occurred_at  TEXT NOT NULL
);
```

Every state transition and inter-agent communication is appended to `incident_timeline` for a full audit trail.

---

## AutoSys CLI Commands

```bash
autorep -J <JOB_NAME> -d       # Job status + last run start/end + exit code
autorep -J <JOB_NAME> -q       # Job definition → std_out_file, std_err_file paths
autorep -J <BOX_NAME> -B       # All child jobs in a box
autorep -J <JOB_NAME> -r 5     # Last 5 run history
```

Output is fixed-width text. The `ST` column is parsed by column position:

```
Job Name                    Last Start           Last End             ST  Ex
--------------------------- -------------------- -------------------- --- --
JOB_INGEST_SCAN             04/14/2026 06:05:01  04/14/2026 06:47:23  FA   1
```

---

## Upstream Agent Deployment

Each processor team deploys their own `upstream_agent/` instance. The monitoring agent only knows the HTTP endpoint (from Confluence) — it has no knowledge of how each processor regenerates files.

**`upstream_agent_config.yaml`** (one per processor):
```yaml
processor_name: PROC_A
agent_port: 8001
monitoring_agent_base_url: "https://monitor-agent.internal:8000"
processor_capabilities:
  supports_on_demand_regeneration: true
  regeneration_command: "ssh proc-a-server '/opt/proc_a/scripts/regenerate_feed.sh {feed_id} {business_date}'"
  typical_regeneration_minutes: 20
  max_retrigger_attempts: 2
  business_hours_only: false
notifications:
  slack_webhook: "https://hooks.slack.com/services/PROC_A_WEBHOOK"
  email_to: "proc-a-team@company.com"
  email_from: "pipeline-alerts@company.com"
sqlite_db_path: "/var/data/proc_a_agent/incidents.db"
```

**Network topology**:
```
Internal network:
  monitor-agent.internal:8000  ──► proc-a-server.internal:8001
                               ──► proc-b-server.internal:8001
                               ──► proc-c-server.internal:8001
  (upstream agents callback back to monitor-agent.internal:8000)
```

---

## Retry & Escalation Policy

| Scenario | Action |
|---|---|
| HTTP retries exhausted (3 attempts: 0s, 5s, 15s) | Immediate escalation |
| ACK received, no callback within 30 min | Timer-based escalation |
| ACK `status=REJECTED` or `status=ERROR` | Immediate escalation |
| Callback `outcome=RETRIGGER_FAILED` | Escalate with full context |
| Callback `outcome=ESCALATED` | Pass-through escalation |

---

## API Endpoints

### Monitoring Agent (`:8000`)

```
POST /api/v1/callbacks/upstream-outcome    # Receives upstream agent async callbacks
POST /api/v1/incidents/trigger             # Manual incident trigger (admin/testing)
GET  /api/v1/incidents                     # List all incidents (filterable by status)
GET  /api/v1/incidents/{incident_id}       # Full incident + timeline
GET  /api/v1/health                        # Scheduler status, Confluence cache age, DB
POST /api/v1/registry/refresh              # Force Confluence cache refresh
```

### Upstream Agent (`:8001`)

```
POST /api/v1/events/missing-feed    # Receives notifications from monitoring agent
GET  /api/v1/health
GET  /api/v1/incidents              # Local incidents this agent is handling
```

---

## `monitor_config.yaml`

```yaml
monitoring_agent:
  host: "0.0.0.0"
  port: 8000
  callback_base_url: "https://monitor-agent.internal:8000"

autosys:
  autoserv_host: "autosys-server.internal"
  watched_boxes:
    - "BOX_DAILY_INGESTION"
  poll_interval_minutes: 5
  log_base_path: "/var/log/autosys"

confluence:
  base_url: "https://confluence.company.com"
  space_key: "OPS"
  page_title: "Pipeline Agent Registry"
  pat_env_var: "CONFLUENCE_PAT"      # Read from env, never hardcoded
  cache_ttl_seconds: 900

claude:
  analysis_model: "claude-opus-4-6"
  routing_model: "claude-haiku-4-5-20251001"
  max_tokens_analysis: 1024
  max_tokens_routing: 256

incident_store:
  db_path: "/var/data/pipeline_monitor/incidents.db"

escalation:
  ops_slack_webhook_env: "OPS_SLACK_WEBHOOK"
  escalation_email_dl: "pipeline-ops-escalation@company.com"
  upstream_response_timeout_minutes: 30

notifications:
  smtp_host: "smtp.company.com"
  smtp_port: 587
  smtp_from: "pipeline-monitor@company.com"
  smtp_user_env: "SMTP_USER"
  smtp_pass_env: "SMTP_PASS"
```

---

## `requirements.txt`

```
anthropic>=0.40.0
fastapi>=0.115.0
uvicorn[standard]>=0.34.0
httpx>=0.27.0
apscheduler>=3.10.0
pydantic>=2.9.0
pyyaml>=6.0.1
python-dotenv>=1.0.0
lxml>=5.3.0
requests>=2.32.0
```

---

## End-to-End Flow Example

**Scenario**: TXN001 feed from PROC_A not arrived by SLA of 06:00

```
06:15 — SLAMonitor fires
  → glob /data/landing/proc_a/TXN_20260415.dat → no match
  → no open incident for TXN001 today
  → incident created: inc-20260415-TXN001-001 (OPEN)
  → EventDispatcher.dispatch_sla_breach()
    → LogAnalyzer (Claude Opus): root_cause=MISSING_FEED, confidence=0.95
    → incident → IN_PROGRESS
    → Slack #pipeline-ops + email ops-team@
    → ConfluenceAgentRegistry → PROC_A endpoint: https://proc-a-server:8001
    → POST /api/v1/events/missing-feed → UpstreamAgentAck(decision=RE_TRIGGER)
    → escalation timer set: 30 min

  PROC_A UPSTREAM AGENT:
  → ResponseCoordinator receives notification
  → ACK returned immediately (decision=RE_TRIGGER)
  → [async] DecisionEngine (Claude Haiku) → RE_TRIGGER confirmed
  → ssh proc-a-server '/opt/proc_a/scripts/regenerate_feed.sh TXN001 20260415'
  → Slack #proc-a-ops notified
  → POST callback_url: outcome=FILE_REGENERATED

  MONITORING AGENT:
  → callback received
  → escalation timer cancelled
  → file confirmed landed in landing zone
  → incident → RESOLVED
  → Slack #pipeline-ops: "TXN001 resolved — file regenerated by PROC_A"
```

---

## Verification Steps

1. `python scripts/bootstrap_db.py` — create SQLite schema
2. Start monitoring agent: `uvicorn monitoring_agent.server:app --port 8000`
3. Start test upstream agent: `uvicorn upstream_agent.server:app --port 8001`
4. Register test processor in Confluence (or mock `ConfluenceAgentRegistry.get_agent_for_processor`)
5. `POST /api/v1/incidents/trigger` with `{"feed_id": "TXN001", "trigger_type": "SLA_BREACH"}`
6. Verify incident in SQLite: `OPEN → IN_PROGRESS`, Slack sent, upstream agent called
7. Check `UpstreamAgentAck` response on upstream agent
8. `POST /api/v1/callbacks/upstream-outcome` with `outcome=FILE_REGENERATED`
9. Verify: incident `RESOLVED`, escalation timer cancelled, resolution Slack sent
10. Escalation test: skip step 8, wait 30 min (or mock `DateTrigger`) → verify `ESCALATED` + CRITICAL Slack
11. AutoSys watcher test: mock `autorep` output with `ST=FA` → verify full pipeline fires
