# OPEVA Job Orchestrator

The Orchestrator accepts jobs, queues them, dispatches them to compatible workers and makes their status, logs and artifacts available. It does not run the simulator itself. AI Training is one execution client: it owns workspaces, dataset versions and experiment configurations. Workers need access to the Orchestrator and their execution inputs, not to Training or its database.

## Submit and follow a job

Use the authenticated execution API at `/api/execution/v1` (service port **8011**). An operator provisions a client token and allowed namespaces. Set `EXECUTION_URL` to the service base URL **without** the API prefix, and supply `EXECUTION_TOKEN` through your environment. With the package installed:

```sh
python -m app.execution_cli inputs input.json    # when registering a dataset snapshot
python -m app.execution_cli submit request.json
python -m app.execution_cli status "$JOB_ID"
python -m app.execution_cli artifacts "$JOB_ID"
```

Use the job ID returned by submission. The [client contract](docs/execution-boundary.md) explains what goes in each request, retries and artifact downloads. Use Training's workspace API to create datasets or manage named experiment configurations.

## Where to look

| Question | Reference |
| --- | --- |
| Where is the queue? Where are the files? What happens on cancellation or worker loss? | [Job storage and lifecycle](docs/jobs.md) |
| How does a worker claim work, report progress and recover an attempt? | [Worker protocol](docs/worker_agent.md) |
| Which settings control hosts, dispatch, image selection and notifications? | [Service settings](app/config.py) |
| Which routes can I inspect locally? | FastAPI at `/docs` on the running service; [Postman collection](postman/OPEVA%20Job%20Orchestrator.postman_collection.json) for existing job and operator routes |
| What changed between versions? | [Release history](docs/releases.md) |

## Run locally

From the repository root, install the package in a virtual environment. Point it at a **development** storage directory and provisioned development database before starting:

```sh
python -m venv .venv
. .venv/bin/activate
pip install -e '.[test]'
export VM_SHARED_DATA="$(pwd)/.local/shared"
export JOBS_DIR="$VM_SHARED_DATA/jobs" QUEUE_DIR="$VM_SHARED_DATA/queue"
export CONFIGS_DIR="$VM_SHARED_DATA/configs" DATASETS_DIR="$VM_SHARED_DATA/datasets"
export JOB_TRACK_FILE="$VM_SHARED_DATA/job_track.json"
# Set JOB_DATABASE_URL and EXECUTION_CLIENTS_FILE for your development instance.
uvicorn app.main:app --host 127.0.0.1 --port 8011
```

Run `pytest` to run the test suite. An unset `JOB_DATABASE_URL` selects the optional file-backed mode, not the production queue. In production, use the dedicated Orchestrator PostgreSQL role, persistent shared storage and operator-provisioned client credentials. A worker ID in `AVAILABLE_HOSTS` describes an eligible destination; check its heartbeat before treating it as online.

Deployment-specific values ship empty: the UI link in notification e-mails (`UI_BASE_URL`), extra CORS origins (`CORS_ALLOWED_ORIGINS`) and the submitter-to-e-mail and display-name maps (`JOB_EMAIL_SUBMITTER_EMAILS`, `JOB_EMAIL_SUBMITTER_NAMES`). Set them in the environment; [`.env.example`](.env.example) lists them with placeholder values.

For installation instructions and pinned examples, see the [Batuta quickstart](https://github.com/Soft-CPS-Research-Group/batuta).

Existing installations should record their worker IDs, allowed origins and notification settings in their private deployment environment before updating. See [.env.example](.env.example). Keep existing worker IDs in `AVAILABLE_HOSTS` and the matching category lists. Set `SLURM_WORKER_ID` and `SLURM_PARTITION_LIMITS` for another Slurm cluster. The previous Slurm worker ID and its published limits are supported for existing deployments. The execution API and the `deucalion_options` field keep their current names.
