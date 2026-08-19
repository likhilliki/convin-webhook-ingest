# Webhook Ingestion Service (`webhook-ingest`)

A robust, idempotent Go webhook ingestion service designed to process telephony call-completion events, maintain accurate per-account analytics, and handle at-least-once delivery guarantees without counter drift.

---

## Requirements

* **Docker & Docker Compose**
* **Go 1.25+**

---

## Quickstart

```bash
# 1. Start Postgres, Redis, and the service
docker compose up -d --build

# 2. Check service health
curl http://localhost:8080/healthz

# 3. Run all tests without cache
go test -count=1 ./...

# 4. Reset database volumes and start clean
make reset
```

The default published host ports are Postgres `5440`, Redis `6380`, and the
service `8080`. Copy `.env.example` to `.env` to override them when needed.

## API Endpoints

### 1. Ingest Call Event

- **POST** `/webhooks/calls`
- **Payload:**

```json
{
	"event_id": "evt_01H8XK2M9P",
	"call_id": "call_9f2ab31c",
	"account_id": "acc_123",
	"status": "completed",
	"duration_sec": 143,
	"recording_url": "https://recordings.example.com/9f2ab31c.wav",
	"occurred_at": "2026-08-13T09:12:00Z"
}
```

- **Supported Statuses:** `completed`, `failed`, `no_answer`

### 2. Get Account Statistics

- **GET** `/accounts/{id}/stats`
- **Response:**

```json
{
	"account_id": "acc_123",
	"call_count": 2,
	"total_duration_sec": 143
}
```

### 3. Health Check

- **GET** `/healthz`
- **Response:** `200 OK`

## Manual Verification (PowerShell / Windows)

You can verify idempotency, deduplication, and stats aggregation directly using PowerShell:

```powershell
# 1. Ingest initial completed call event
$body = @{
		event_id = "evt_01H8XK2M9P"
		call_id = "call_9f2ab31c"
		account_id = "acc_123"
		status = "completed"
		duration_sec = 143
		recording_url = "https://recordings.example.com/9f2ab31c.wav"
		occurred_at = "2026-08-13T09:12:00Z"
} | ConvertTo-Json

Invoke-RestMethod -Uri "http://localhost:8080/webhooks/calls" -Method Post -Body $body -ContentType "application/json"
# Returns: status -> accepted

# 2. Test idempotency (send the exact same event again)
Invoke-RestMethod -Uri "http://localhost:8080/webhooks/calls" -Method Post -Body $body -ContentType "application/json"
# Returns: status -> accepted (deduplicated; does not increment counts)

# 3. Ingest second unique call event (failed status)
$body2 = @{
		event_id = "evt_02H8XK2M9Q"
		call_id = "call_9f2ab31d"
		account_id = "acc_123"
		status = "failed"
		duration_sec = 0
		recording_url = ""
		occurred_at = "2026-08-13T09:15:00Z"
} | ConvertTo-Json

Invoke-RestMethod -Uri "http://localhost:8080/webhooks/calls" -Method Post -Body $body2 -ContentType "application/json"
# Returns: status -> accepted

# 4. Verify account stats
Invoke-RestMethod -Uri "http://localhost:8080/accounts/acc_123/stats" -Method Get
```

### Verified Output

```text
account_id call_count total_duration_sec
---------- ---------- ------------------
acc_123             2                143
```

This confirms `call_count` is 2 instead of 3: the duplicate delivery was safely deduplicated without counter drift.

## Architectural Decisions & Scaling

Refer to [SOLUTION.md](SOLUTION.md) for:

- Root-cause analysis for the fixed defects.
- PostgreSQL uniqueness and transaction decisions versus Redis deduplication.
- The scalability roadmap for handling 10,000 requests per second with durable queues and worker pools.
  
