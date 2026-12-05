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
| Which contracts must I preserve when changing the service? | [Agent guide](AGENTS.md) |
| Which routes can I inspect locally? | FastAPI at `/docs` on the running service; [Postman collection](postman/OPEVA%20Job%20Orchestrator.postman_collection.json) for existing job and operator routes |
| What changed between versions? | [Release history](docs/releases.md) |

## Run locally

Use Python 3.11 as in CI and the Docker image. From a fresh checkout, install
the package in a virtual environment. Select disposable local storage before
starting. Use development credentials and databases only.

```sh
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[test]'
export VM_SHARED_DATA="$(mktemp -d)"
export JOBS_DIR="$VM_SHARED_DATA/jobs" QUEUE_DIR="$VM_SHARED_DATA/queue"
export CONFIGS_DIR="$VM_SHARED_DATA/configs" DATASETS_DIR="$VM_SHARED_DATA/datasets"
export JOB_TRACK_FILE="$VM_SHARED_DATA/job_track.json"
export JOB_EMAIL_NOTIFICATIONS_ENABLED=false EXECUTION_PIN_IMAGES=false
unset JOB_DATABASE_URL EXECUTION_CLIENTS_FILE
# Set EXECUTION_CLIENTS_FILE to exercise authenticated execution requests.
python -m uvicorn app.main:app --host 127.0.0.1 --port 8011
```

The recipe selects the file-backed mode. To exercise SQL startup, set
`JOB_DATABASE_URL` to a separate disposable database before starting. Production
uses the dedicated Orchestrator PostgreSQL role, persistent shared storage and
operator-provisioned client credentials. A worker ID in `AVAILABLE_HOSTS`
describes an eligible destination. In `/hosts`, check `last_seen` for actual
heartbeat freshness. Assigned active work can also make `online` true.
Discard the temporary storage after stopping the local process.

Deployment-specific values ship empty: the UI link in notification e-mails (`UI_BASE_URL`), extra CORS origins (`CORS_ALLOWED_ORIGINS`) and the submitter-to-e-mail and display-name maps (`JOB_EMAIL_SUBMITTER_EMAILS`, `JOB_EMAIL_SUBMITTER_NAMES`). Set them in the environment; [`.env.example`](.env.example) lists them with placeholder values.

For installation instructions and pinned examples, see the [Batuta quickstart](https://github.com/Soft-CPS-Research-Group/batuta).

Existing installations should record their worker IDs, allowed origins and notification settings in their private deployment environment before updating. See [.env.example](.env.example). Keep existing worker IDs in `AVAILABLE_HOSTS` and the matching category lists. Set `SLURM_WORKER_ID` and `SLURM_PARTITION_LIMITS` for another Slurm cluster. The previous Slurm worker ID and its published limits are supported for existing deployments. The execution API and the `deucalion_options` field keep their current names.

## Test

In a development shell, clear inherited database settings before running the
file and SQLite suite:

```sh
unset JOB_DATABASE_URL TEST_JOB_DATABASE_URL TEST_TRANSFER_DATABASE_URL
python -m pytest -q
```

To include PostgreSQL queue, submission and transfer cases, leave the service's
`JOB_DATABASE_URL` unset. Set `TEST_JOB_DATABASE_URL` and
`TEST_TRANSFER_DATABASE_URL` to two distinct disposable databases whose names
start with `orchestrator_`, then run the same suite. Those tests delete rows and
recreate tables. The [CI workflow](.github/workflows/ci.yml) creates the pair
on PostgreSQL 15 before its mandatory integration step.
