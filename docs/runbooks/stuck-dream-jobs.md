# Runbook: Stuck Dream Jobs

## Symptom
`dream_jobs` remain in `running` past `MEMORY_DREAM_LEASE_SECONDS` (default `300s`).

## Diagnosis
1. Inspect `dream.sqlite3`:
   `sqlite3 .memory_data/dream.sqlite3 "SELECT job_id, status, attempt, record_json FROM dream_jobs WHERE status='running';"`
2. Confirm the owning worker stopped heartbeating (`DreamQueue.heartbeat`).

## Remediation
1. Restart the worker or call `DreamQueue.reap_stuck_jobs(lease_timeout_seconds=300, max_attempts=3)`.
2. Reaped jobs return to `pending`; stale completions from old attempts are rejected with `StaleDreamAttemptError`.
