# Worker Agent Integration Guide

This document summarises the contract between the Job Orchestrator API and any worker
agent implementation. The full job lifecycle, payload schema, and ops controls
are documented in [Job storage and lifecycle](jobs.md).

## Queue Semantics
- The Orchestrator owns queue reservations. Claim work through the API, regardless of the storage backend.
- Agents obtain work by POSTing to `/api/agent/next-job` with their
  `worker_id` and supported `capabilities`. Workers implementing attempt
  fencing advertise `"attempt_fencing_v1"`. The server reserves the first
  eligible job after checking host requirements, profile, image and capabilities.
- Automatic GPU jobs require a GPU-capable worker. The configured Slurm,
  Jetson and Union types are classified as GPU-capable. Other workers advertise
  support with `info.gpu_enabled=true` or another supported flag such as
  `has_gpu` or `cuda_available`.
- The configured `SLURM_WORKER_ID` (default `deucalion`) takes only jobs
  explicitly pinned to that host. `deucalion_options` retains its existing
  name for client compatibility.
- Workers in `UNION_WORKER_HOSTS` are treated as GPU-only. Select one explicitly
  with `target_host` or allow automatic selection with `target_worker_profile="gpu"`.
- Workers listed in `PERSISTENT_RECOVERY_WORKER_HOSTS` may persist a durable
  `.worker/union.json` state. While that state is non-terminal, or its terminal
  outcome is not yet acknowledged, stale reconciliation preserves the job for
  the same worker instead of placing it back in the queue.
- The response to `/api/agent/next-job` includes the fully populated payload
  (image, command, volumes, env, job name) derived from orchestrator metadata, so
  agents do not read the queue directly.
- For capable workers, the dispatch response also contains `attempt_number`,
  `attempt_protocol="attempt_fencing_v1"` and an opaque `attempt_token`. Every
  subsequent `/api/agent/job-status` publication for that execution must echo
  the same number and token. Requeue invalidates the token immediately. HTTP 409
  with `detail.code=stale_job_attempt` is the signal to stop the superseded
  execution. Other 409 responses can indicate an invalid state transition.
  The Orchestrator persists a token hash.
- Capability negotiation permits rolling upgrades. Legacy jobs remain
  compatible with legacy workers. Once a job has used attempt fencing, it stays
  fenced and is no longer eligible for dispatch to a legacy worker.
- A Docker job first dispatched with both `attempt_fencing_v1` and
  `attempt_artifacts_v1` stores each attempt separately. Future dispatches
  require a worker with that artifact capability. Preserve the original
  submitted configuration and the relative links to the current attempt.
- Once dispatched, the orchestrator marks the job as `dispatched` and updates
  `target_host` in `job_info.json` and the job registry. Agents are expected to
  begin execution immediately; should they choose not to run the job they
  must call `/api/agent/job-status` with a terminal status so the queue can be
  resubmitted manually.

## Lifecycle Hooks

Poll `GET /api/agent/status/{job_id}` for stop requests.
- **Start:** POST `/api/agent/job-status` with `status="running"` (include
  `worker_id`, `worker_version`, `container_id`, `container_name`, and the
  dispatch attempt fields when supplied).
- **Progress heartbeat:** while running, POST periodic `status="running"`
  updates to refresh `status_updated_at` and avoid stale-job handling.
- **Completion:** POST `/api/agent/job-status` with
  `status="finished"` or `"failed"` plus `worker_id` and optional
  container metadata.
- **Stop requested:** if the API sets `status="stop_requested"`, the worker
  must terminate the container and respond with `status="stopped"`.
- **Union result recovery:** after successful remote compute, POST
  `status="recovering"` until the validated result is installed locally and
  remote cleanup completes. A `union_recover_job` worker command resumes the
  persisted recovery state without submitting a new remote execution. The
  worker also scans `.worker/union-recovery-request.json`, which preserves the
  request across an Orchestrator restart before command delivery.
- **Cancellation:** queued jobs can be cancelled by the API (`canceled`).

## Heartbeats
- Agents must send a heartbeat at least every
  `WORKER_HEARTBEAT_INTERVAL` seconds (default 30) by POSTing to
  `/api/agent/heartbeat` with `{"worker_id": ..., "info": {...}}`. The
  orchestrator records the timestamp and optional free-form info block.
- Worker implementations should include `info.worker_version` in heartbeat
  payloads. The orchestrator also accepts `worker_version` on every
  `/api/agent/job-status` request and exposes the latest status publication
  version in `/hosts` as `info.worker_version` and `info.last_status_worker_version`.
- For the Slurm worker, `/hosts` also exposes `info.partition_limits`; UI clients can
  use this to keep Slurm walltime controls aligned with server validation.
- `/hosts` shows `online` for a heartbeat within `HOST_HEARTBEAT_TTL` seconds
  (default 60), or for a host with assigned active work. Use `last_seen` when
  checking heartbeat freshness. Offline hosts remain visible with their queue.

## Capacity and mounts

Workers claim work only when they have capacity; the server can also constrain dispatch by host, compute profile or destination-specific limits. A Docker worker must make the shared data visible to the job at the path in its dispatch payload. A Union bridge transfers the required inputs and returns results to the server; the remote task does not mount the server's NFS share. See the [worker implementation and setup guides](https://github.com/Soft-CPS-Research-Group/job_worker_agent).
