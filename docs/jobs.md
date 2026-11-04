# Job storage and lifecycle

PostgreSQL is authoritative for production job records, queue reservations, submission identity and job organization. The HTTP API is the supported way to read and change execution state. Workers claim jobs via the [agent protocol](worker_agent.md); they never query SQL or claim files themselves.

## Persistent files

Under `VM_SHARED_DATA` (default `/opt/opeva_shared_data`), inspect `jobs/<job_id>/` for the resolved configuration, job/status metadata, logs, progress and results. Model bundles and checkpoints exist only if the job produced them. Fenced attempts can have separate working directories under `.attempts/`. On successful installation, `.worker/result-storage.json` records file totals; Union recovery also uses `.worker/union.json`. Preserve the filesystem alongside database backups: a database restore alone does not restore model files.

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
- `dispatched -> queued` when status updates are stale or worker disappears
- `running|stop_requested -> failed` when status updates are stale or worker
  disappears
- `recovering` is preserved until the durable Union result is installed or an
  operator stops it. It is never redistributed to another worker.

Invalid transitions return HTTP 409 on `/api/agent/job-status`.
Repeated updates with the same status are accepted (idempotent).

## Recovery

For a Union job whose remote compute succeeded, the operator recovery action retries result transfer and installation without submitting compute again. Check the job status, last worker heartbeat and attempt before requeueing: a disconnected worker may still be running. Workers that support attempt fencing must echo the current token and number; a superseded attempt cannot publish results as the current one.

For API calls and downloads see the [execution client contract](execution-boundary.md). See [service settings](../app/config.py) for heartbeat TTL, stale status thresholds and persistent recovery hosts.
