# Job storage and lifecycle

PostgreSQL is authoritative for production job records, queue reservations, submission identity and job organization. The HTTP API is the supported way to read and change execution state. Workers claim jobs via the [agent protocol](worker_agent.md); they never query SQL or claim files themselves.

## Persistent files

Under `VM_SHARED_DATA` (default `/opt/opeva_shared_data`), inspect `jobs/<job_id>/`
for the resolved configuration, `status.json`, job metadata, logs, progress and
results. The service updates the status file and SQL metadata on the locked job
update path, and several reads use the file. On successful installation,
`.worker/result-storage.json` records file totals. Union recovery also uses
`.worker/union.json`. Include registered snapshots under `DATASETS_DIR` and
the `.execution-sources` directory alongside `JOBS_DIR` to restore queued
versioned jobs. Back up the shared files and database at the same recovery point.

Negotiated Docker attempt isolation retains the submitted config and exposes
the current `.attempts/<n>/jobs/<job_id>` through relative links. Preserve both
the links and their targets in backups. For copying the SQL registry to a new
logical database, use the [database transfer verifier](../app/utils/database_transfer.py)
and the reviewed deployment procedure with source writers stopped before copy.

The dataset catalog belongs to Training. The executor consumes frozen input references, not mutable catalog names. For Docker jobs, the dispatch payload supplies the mounts and the configuration path visible inside the job container. Union stages inputs remotely and installs results back into the shared job directory.

**Optional file-backed mode:** when `JOB_DATABASE_URL` is unset, the development/legacy store can use `job_track.json`, queue files and folder metadata on disk. These files are not the production SQL registry. For importing an old installation, the [importer](../app/migrate_store.py) supports rehearsal before applying changes. Do not run an import as part of normal startup or restore an old JSON snapshot over new SQL executions.

## Job States
All states (from `app/status.py`):
- `launching`
- `queued`
- `dispatched`
- `setup`
- `running`
- `recovering`
- `stop_requested`
- `stopped`
- `finished`
- `failed`
- `canceled`
- `not_found` (utility)
- `unknown` (utility)

### Normal Transition Paths
- `launching -> queued -> dispatched -> setup -> running -> finished|failed`
- Union success: `running -> recovering -> finished`

### Stop Flow
- `dispatched|setup|running|recovering -> stop_requested -> stopped`

### Cancel Before Start
- `launching|queued -> canceled`

### Stale Handling
- `dispatched|setup -> queued` when job status goes stale or a worker's last
  heartbeat exceeds the offline grace period. Requeue invalidates the old attempt.
- `running|stop_requested -> failed` under the same stale conditions. Current
  active-job evidence from the worker or Slurm can preserve work whose status
  update alone has gone stale.
- `recovering` is preserved until the durable Union result is installed or an
  operator stops it. It is never redistributed to another worker.

Invalid transitions return HTTP 409 on `/api/agent/job-status`.
Repeated updates with the same status are accepted (idempotent).

## Recovery

For a failed or recovering Union job whose remote compute succeeded, use
`POST /api/execution/v1/ops/jobs/{job_id}/recover` with the owning client. The
operator recovery action retries result transfer and installation for the existing run.
It requires the recorded run and either an installed artifact or a remote result
location still available for recovery. The worker also scans its durable request
file after a restart. Check the job status, last worker heartbeat and attempt before
requeueing because a disconnected worker may still be running. Workers that support
fencing must echo the current attempt number and token. [Recovery tests](../tests/test_api_jobs.py)

For API calls and downloads see the [execution client contract](execution-boundary.md). See [service settings](../app/config.py) for heartbeat TTL, stale status thresholds and persistent recovery hosts.
